package ssafy.a508.logcollector.store;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.springframework.stereotype.Component;

import com.clickhouse.client.api.query.GenericRecord;

import ssafy.a508.logcollector.pipeline.NoiseRules;
import ssafy.a508.logcollector.pipeline.NoiseRules.Rule;
import ssafy.a508.logcollector.role.ApiRole;

/**
 * BUF-304 숨긴 로그 요약. 장비 · 기간의 물리 행을 노이즈 분류 × 종류(grp/ev · 레벨)로 묶어 건수 · 원문 바이트 ·
 * 처음/마지막 시각을 내고, 반복 대기 규칙은 대기 구간 수 · 가장 긴 구간을 더한다. 신호(none)는 종류 없이 건수만 센다.
 */
@Component
@ApiRole
public class NoiseReader {

    /** none은 종류를 비워 한 줄로 합친다. 한 번 읽어 total · hidden · 종류별 값을 함께 낸다. */
    // 결정 0055(0050 대체): FINAL도 같은 줄 묶기도 없이 물리 행을 그대로 센다(병합 전 사본은 사본 수만큼).
    private static final String GROUPS = """
            SELECT noise_class, g, e, l, count() AS n, sum(bytes) AS raw_bytes,
                   toUnixTimestamp64Milli(min(t)) AS first_ms, toUnixTimestamp64Milli(max(t)) AS last_ms
            FROM (
                SELECT %s AS noise_class,
                       if(noise_class = 'none', '', toString(event_group)) AS g,
                       if(noise_class = 'none', '', toString(event_name)) AS e,
                       if(noise_class = 'none', '', toString(level)) AS l,
                       raw_bytes AS bytes, event_time AS t
                FROM %s
            """ + LogReader.WHERE + """
            )
            GROUP BY noise_class, g, e, l
            ORDER BY noise_class, n DESC, g, e, l
            """;

    /**
     * 규칙 하나의 대기 구간. 장비 · 구간 키(data의 한 값)별로 시각을 정렬하고 간격이 maxGapMs를 넘는 곳에서 자른다.
     * 구간 길이는 첫 줄과 마지막 줄의 시각 차(ms)다. 장비를 생략한 조회(전체 장비)에서도 다른 차량의 같은 노드가 섞이지 않는다.
     * FINAL을 쓰지 않는다: 같은 줄의 사본은 같은 시각이라 간격 0으로 구간을 나누지 않고 길이도 같다(DSH-528).
     */
    private static final String EPISODES = """
            SELECT g, e, l, sum(length(segs)) AS episodes,
                   max(arrayMax(arrayMap(s -> s[-1] - s[1], segs))) AS longest_ms
            FROM (
                SELECT g, e, l, arraySplit((x, d) -> d > %d, ts, arrayDifference(ts)) AS segs
                FROM (
                    SELECT device_id, toString(event_group) AS g, toString(event_name) AS e, toString(level) AS l,
                           JSONExtractRaw(data_json, %s) AS episode_key,
                           arraySort(groupArray(toUnixTimestamp64Milli(event_time))) AS ts
                    FROM %s
            """ + LogReader.WHERE + """
                      AND %s = %s AND %s
                    GROUP BY device_id, g, e, l, episode_key
                )
            )
            GROUP BY g, e, l
            """;

    private final LogReader reader;
    private final String noiseRules;
    private final String groupsSql;
    private final List<String> episodeSql = new ArrayList<>();

    /** 쿼리 실행(자원 상한 · 파라미터 인코딩)은 {@link LogReader#query}를 같이 쓴다. */
    public NoiseReader(LogReader reader, StoreProperties props, NoiseRules rules) {
        this.reader = reader;
        this.noiseRules = rules.version();
        String table = props.clickhouse().table();
        this.groupsSql = GROUPS.formatted(rules.classExpression(), table);
        for (Rule r : rules.episodeRules()) {
            episodeSql.add(EPISODES.formatted(r.episode().maxGapMs(), "'" + r.episode().key() + "'",
                    table, rules.classExpression(), "'" + r.noiseClass() + "'", r.condition()));
        }
    }

    public NoiseSummary summarize(String deviceId, Instant from, Instant to) {
        Map<String, Object> params = LogReader.window(deviceId, from, to);
        Map<String, long[]> episodes = new LinkedHashMap<>();
        for (String sql : episodeSql) {
            for (GenericRecord r : reader.query(sql, params)) {
                episodes.put(key(r.getString("g"), r.getString("e"), r.getString("l")),
                        new long[] {r.getLong("episodes"), r.getLong("longest_ms")});
            }
        }
        long total = 0;
        long signal = 0;
        List<NoiseGroup> groups = new ArrayList<>();
        for (GenericRecord r : reader.query(groupsSql, params)) {
            long n = r.getLong("n");
            total += n;
            String cls = r.getString("noise_class");
            if (NoiseRules.NONE.equals(cls)) {
                signal += n;
                continue;
            }
            String g = r.getString("g");
            String e = r.getString("e");
            String l = r.getString("l");
            long[] ep = episodes.get(key(g, e, l));
            groups.add(new NoiseGroup(cls, g, e, l, n, r.getLong("raw_bytes"),
                    Instant.ofEpochMilli(r.getLong("first_ms")), Instant.ofEpochMilli(r.getLong("last_ms")),
                    ep == null ? null : ep[0], ep == null ? null : ep[1]));
        }
        return new NoiseSummary(noiseRules, total, total - signal, groups);
    }

    private static String key(String g, String e, String l) {
        return g + '/' + e + '/' + l;
    }

    /** total = 기간의 물리 행 전부(결정 0055), hidden = 그중 노이즈(periodic + repeat). groups는 노이즈만, 분류 → 건수 많은 순. */
    public record NoiseSummary(String noiseRules, long total, long hidden, List<NoiseGroup> groups) {
    }

    /**
     * 노이즈 종류 하나의 요약. rawBytes는 원문 길이 합(줄바꿈 제외, 압축 전). episodes · longestEpisodeMs는
     * 대기 구간 규칙이 있는 종류만 값이 있고 나머지는 null.
     */
    public record NoiseGroup(String noiseClass, String eventGroup, String eventName, String level, long count,
                             long rawBytes, Instant firstEventTime, Instant lastEventTime, Long episodes,
                             Long longestEpisodeMs) {
    }
}
