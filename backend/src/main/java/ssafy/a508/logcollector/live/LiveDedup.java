package ssafy.a508.logcollector.live;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * identity {@code (device_id, source, offset)} 재전송 중복 판정(§6-3). Fluent Bit 재전송 · 프로듀서 재시도는 같은 파일의 옛 offset이 다시
 * 오는 것이므로, (장비, 파일)마다 지금까지의 최대 offset과 최근 offset 몇 개를 기억한다.
 *
 * <ul>
 *   <li>offset이 최대값보다 크면 새 줄(가장 흔한 경우 — 스캔 없음).</li>
 *   <li>최대값 이하인데 최근 목록에 있으면 중복.</li>
 *   <li>최대값 이하인데 목록에 없으면 늦게 도착한 다른 줄로 보고 받는다(순서 바뀜은 프론트 계산기가 late로 거른다).</li>
 * </ul>
 * 장비마다 파일은 최근 {@value #SOURCES_PER_DEVICE}개만 기억한다(파일은 시간 단위로 바뀐다). 한 장비의 상태 안에서만 쓰므로 동기화하지 않는다.
 */
final class LiveDedup {

    static final int SOURCES_PER_DEVICE = 8;

    private final int ring;
    private final Map<String, Recent> bySource = new LinkedHashMap<>(SOURCES_PER_DEVICE, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, Recent> eldest) {
            return size() > SOURCES_PER_DEVICE;
        }
    };

    LiveDedup(int ring) {
        this.ring = ring;
    }

    /** 이 identity를 이미 봤으면 true. 처음이면 기억하고 false. */
    boolean seen(String source, long offset) {
        Recent r = bySource.computeIfAbsent(source, s -> new Recent(ring));
        return r.seen(offset);
    }

    private static final class Recent {
        private final long[] offsets;
        private int next;
        private long max = -1;

        Recent(int ring) {
            this.offsets = new long[ring];
            Arrays.fill(offsets, -1);
        }

        boolean seen(long offset) {
            if (offset > max) {
                max = offset;
                remember(offset);
                return false;
            }
            for (long o : offsets) {
                if (o == offset) {
                    return true;
                }
            }
            remember(offset);
            return false;
        }

        private void remember(long offset) {
            offsets[next] = offset;
            next = (next + 1) % offsets.length;
        }
    }
}
