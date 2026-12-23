package ssafy.a508.logcollector.live;

import java.util.Arrays;

/**
 * DSH-524 한 차량의 최근 줄 수 · ERROR 줄 수(수집 서버 수신 시각 1초 칸, 최근 {@value #SLOTS}초). 상단 바 '이상'의 오류 비율 판정용.
 * 칸마다 그 초를 적어 두고, 다른 초가 오면 그 칸을 비우고 새로 센다. 칸보다 오래된 줄(재생 · 늦게 온 줄)은 버린다.
 */
final class LineCounts {

    static final int SLOTS = 64;

    private final long[] second = new long[SLOTS];
    private final int[] lines = new int[SLOTS];
    private final int[] errors = new int[SLOTS];

    LineCounts() {
        Arrays.fill(second, Long.MIN_VALUE);
    }

    void add(long receivedAtMs, int n, int e) {
        long s = Math.floorDiv(receivedAtMs, 1000L);
        int i = (int) Math.floorMod(s, (long) SLOTS);
        if (second[i] != s) {
            if (second[i] > s) {
                return;
            }
            second[i] = s;
            lines[i] = 0;
            errors[i] = 0;
        }
        lines[i] += n;
        errors[i] += e;
    }

    /** nowMs 가 든 초부터 거슬러 windowMs(초 단위로 올림) 안의 합 {줄 수, ERROR 줄 수} */
    int[] sum(long nowMs, long windowMs) {
        long to = Math.floorDiv(nowMs, 1000L);
        long from = to - Math.max(1, (windowMs + 999) / 1000) + 1;
        int n = 0;
        int e = 0;
        for (int i = 0; i < SLOTS; i++) {
            if (second[i] >= from && second[i] <= to) {
                n += lines[i];
                e += errors[i];
            }
        }
        return new int[] {n, e};
    }
}
