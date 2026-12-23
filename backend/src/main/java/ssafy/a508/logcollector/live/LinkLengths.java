package ssafy.a508.logcollector.live;

import java.util.HashMap;
import java.util.Map;

/**
 * 레일 맵의 링크 길이 조회(D1 — 계약 v0.3 검토 초안). 상태 송신이 "출발 노드에서 나가는 링크 위 자리"인지 판단할 때 쓴다:
 * {@code nextNode ≠ curNode}이고 {@code 0 ≤ remainMm ≤ curNode→nextNode 링크 길이}. 프론트 계산기({@code live.ts} placeOf)와 같은 기준이다.
 *
 * <p>맵을 쓸 수 없으면({@link #available()} false) 길이 확인 없이 "{@code remainMm}가 있고 0 이상이면 링크 위"로 본다(대안 규칙 —
 * 길이 범위 밖 값에서 프론트와 차이가 날 수 있다). 허브 스레드에서 상태 송신마다 부르므로 가벼워야 한다.
 */
public interface LinkLengths {

    /** 맵을 쓸 수 있는가. false면 {@link #lengthMm}은 의미 없다 */
    boolean available();

    /** from → to 링크 길이(mm). 맵에 그 링크가 없으면 -1 */
    int lengthMm(int from, int to);

    /** 맵 없음(대안 규칙). */
    LinkLengths NONE = new LinkLengths() {
        @Override
        public boolean available() {
            return false;
        }

        @Override
        public int lengthMm(int from, int to) {
            return -1;
        }
    };

    static long key(int from, int to) {
        return ((long) from << 32) | (to & 0xffffffffL);
    }

    /** 고정 링크 표(시험 · 맵 스냅샷). key = {@link #key(int, int)}, 값 = 길이(mm). */
    static LinkLengths of(Map<Long, Integer> lengths) {
        Map<Long, Integer> copy = new HashMap<>(lengths);
        return new LinkLengths() {
            @Override
            public boolean available() {
                return true;
            }

            @Override
            public int lengthMm(int from, int to) {
                Integer v = copy.get(key(from, to));
                return v == null ? -1 : v;
            }
        };
    }
}
