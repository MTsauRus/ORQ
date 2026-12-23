package ssafy.a508.logcollector.api;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

import tools.jackson.databind.ObjectMapper;

import ssafy.a508.logcollector.cache.CacheType;
import ssafy.a508.logcollector.cache.QueryCache;
import ssafy.a508.logcollector.store.DocumentedLogReader;

/**
 * DSH-530 로그 검색({@code POST /api/v1/logs/search} · {@code /failures/search}) 결과 캐시. ttl 1초(사용자 결정) —
 * 같은 기기를 보는 여러 화면 · 탭이 5초마다 같은 조건으로 부를 때 DB 조회를 한 번으로 줄인다. 화면은 이미 {@code to}를 초로 내려 보낸다.
 *
 * <p>캐시는 검색 동시 실행 상한(QueryGate, 리더 안) <b>앞</b>에 있다. 적중 · 진행 중 적재를 기다리는 호출은 상한 자리를 쓰지 않는다.
 * 성공만 담는다 — StoreException은 "동시 실행 상한 도달"도 뜻하므로 담으면 잠깐의 혼잡이 1초 동안 실패로 굳는다.
 *
 * <p>무게: 리더가 8 MiB 응답 상한을 검사하며 이미 센 응답 JSON 바이트 × {@value #HEAP_FACTOR}. 행 하나는 LinkedHashMap(필드 약 30개)이라
 * 항목 · 문자열 · Instant · 숫자 상자 객체 머리가 붙어 힙에서 JSON의 약 2~4배다(긴 search_text가 많으면 2배 쪽). 넉넉한 쪽(4)으로
 * 잡아 {@code oht.cache.max-bytes}가 실제 힙을 넘지 않게 한다. 다시 직렬화하거나 객체 그래프를 재지 않으므로 비용이 없다.
 */
public class LogSearchCache {

    static final Duration TTL = Duration.ofSeconds(1);
    static final int HEAP_FACTOR = 4;
    static final String SEARCH = "logs.search";
    static final String FAILURES = "logs.failures";
    private static final CacheType<DocumentedLogReader.Sized> SIZED = CacheType.of(DocumentedLogReader.Sized.class)
            .weighedBy(s -> s.jsonBytes() * HEAP_FACTOR);
    private static final ObjectMapper KEY_JSON = new ObjectMapper();

    private final QueryCache cache;
    private final DocumentedLogReader reader;

    public LogSearchCache(QueryCache cache, DocumentedLogReader reader) {
        this.cache = cache;
        this.reader = reader;
    }

    public DocumentedLogReader.Page search(DocumentedLogQuery q, boolean failures) {
        return cache.get(key(q, failures), TTL, SIZED, () -> reader.searchSized(q, failures)).page();
    }

    /**
     * {@code logs.search|{…}} · {@code logs.failures|{…}}. 결과가 같은 요청은 같은 키가 되게 정규화한다.
     * <ul>
     *   <li>기본값은 {@link DocumentedLogQuery#of}가 채운 값(limit · noise · from · to). 시각은 쿼리가 쓰는 epoch 밀리초</li>
     *   <li>배열 필터(device_ids · loggers · levels · groups · types)는 정렬 · 중복 제거 — SQL이 {@code IN [...]}이고
     *       ERROR · FATAL만인지 판정({@code errorLevelsOnly})도 집합 기준이라 결과가 같다. 대소문자는 그대로(일치가 대소문자를 가린다)</li>
     *   <li>only_errors 는 참일 때만(없음 = 거짓). text · message · method · 식별자 · data 조건은 그대로(data는 순서 유지)</li>
     *   <li>커서가 있으면 {@code to}를 키에서 뺀다. of()가 커서 시각 &lt; to를 확인했고(둘 다 밀리초 정밀도), 리더는 모든 단계에서
     *       {@code event_time <= 커서 시각}을 붙이고 1단계 상한도 {@code min(to, 커서 + 1ms) = 커서 + 1ms}라 {@code to}가 결과에 닿지 않는다</li>
     * </ul>
     */
    static String key(DocumentedLogQuery q, boolean failures) {
        var r = q.request();
        Map<String, Object> k = new LinkedHashMap<>();
        k.put("from", q.from().toEpochMilli());
        if (r.cursor() == null) {
            k.put("to", q.to().toEpochMilli());
        } else {
            var c = r.cursor();
            // 리더와 같은 해석(Instant.parse → 밀리초)
            k.put("cursor", List.of(Instant.parse(c.event_time()).toEpochMilli(), c.device_id(), c.source(), c.offset()));
        }
        k.put("limit", q.limit());
        k.put("noise", q.noise().name());
        set(k, "device_ids", r.device_ids());
        set(k, "loggers", r.loggers());
        set(k, "levels", r.levels());
        set(k, "groups", r.groups());
        set(k, "types", r.types());
        put(k, "method", r.method());
        if (Boolean.TRUE.equals(r.only_errors())) k.put("only_errors", true);
        put(k, "text", r.text());
        put(k, "message", r.message());
        if (r.carrier_id() != null) k.put("carrier_id", List.of(r.carrier_id().value(), r.carrier_id().match()));
        if (r.port_id() != null) k.put("port_id", List.of(r.port_id().value(), r.port_id().match()));
        put(k, "node", r.node());
        put(k, "alarm_code", r.alarm_code());
        if (r.data() != null) {
            List<List<String>> data = new ArrayList<>(r.data().size());
            // 값은 JSON 표기 그대로 — 문자열 "1"과 숫자 1을 가른다
            for (var d : r.data()) data.add(List.of(d.path(), d.op(), d.value().toString()));
            k.put("data", data);
        }
        return (failures ? FAILURES : SEARCH) + "|" + KEY_JSON.writeValueAsString(k);
    }

    private static void set(Map<String, Object> k, String name, List<String> values) {
        if (values != null) k.put(name, List.copyOf(new TreeSet<>(values)));
    }

    private static void put(Map<String, Object> k, String name, Object value) {
        if (value != null) k.put(name, value);
    }
}
