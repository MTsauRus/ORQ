package ssafy.a508.logcollector.store;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/** 입력은 모두 지어낸 data다(원문 아님). */
class EventSummaryTest {

    @Test
    void err와_reason을_먼저_두고_이벤트별_필드를_원본_키_순서가_아닌_정한_순서로_잇는다() {
        String data = "{\"mth\":\"FakeMethod\",\"node\":101,\"phase\":\"start\",\"reason\":\"FAKE_STOP\"}";

        assertThat(EventSummary.of("MOT", "HALT", data)).isEqualTo("reason=FAKE_STOP · phase=start · node=101");
    }

    @Test
    void 값은_원문_글자_그대로_쓴다_숫자_표기를_바꾸지_않는다() {
        String data = "{\"mth\":\"m\",\"result\":\"ok\",\"leftover\":1.50,\"x\":-0.0}";

        assertThat(EventSummary.of("POS", "TAG_ADJUST", data)).isEqualTo("result=ok · leftover=1.50");
        assertThat(EventSummary.scalars(data)).containsEntry("x", "-0.0");
    }

    @Test
    void null_빈값_객체_긴배열_80자_넘는_값은_자르지_않고_뺀다() {
        String longValue = "a".repeat(81);
        String data = "{\"seq\":[\"GO\",\"WAIT\"],\"latch\":\"\",\"reason\":null,\"o\":{\"k\":1},"
                + "\"pos\":[1,2,3,4,5],\"mix\":[1,{\"k\":2}],\"to\":\"" + longValue + "\"}";

        assertThat(EventSummary.of("MOT", "RUN_SAMPLE", data)).isEqualTo("seq=GO,WAIT");
        assertThat(EventSummary.scalars(data)).containsOnlyKeys("seq");
    }

    @Test
    void 표에_없는_이벤트는_mth를_뺀_앞쪽_필드_세_개() {
        String data = "{\"mth\":\"m\",\"a\":\"1\",\"b\":2,\"c\":true,\"d\":\"4\"}";

        assertThat(EventSummary.of("NEW", "EVENT", data)).isEqualTo("a=1 · b=2 · c=true");
    }

    @Test
    void 비었거나_깨진_data는_빈_문자열이고_문구를_지어_넣지_않는다() {
        assertThat(EventSummary.of("MOT", "HALT", "")).isEmpty();
        assertThat(EventSummary.of("MOT", "HALT", null)).isEmpty();
        assertThat(EventSummary.of("MOT", "HALT", "{\"phase\":")).isEmpty();
        assertThat(EventSummary.of("MOT", "HALT", "[1]")).isEmpty();
        assertThat(EventSummary.of("MOT", "HALT", "{\"mth\":\"m\",\"x\":1}")).isEmpty();
    }

    @Test
    void 표는_스키마_파일에서_읽는다() {
        assertThat(EventSummary.FIELDS).containsEntry("MOT/HALT", java.util.List.of("phase", "node"));
    }
}
