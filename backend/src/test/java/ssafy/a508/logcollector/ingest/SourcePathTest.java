package ssafy.a508.logcollector.ingest;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class SourcePathTest {

    private final SourcePath path = new SourcePath("/logs");

    @Test
    @DisplayName("mount root를 떼고 실행 폴더부터의 상대 경로를 남긴다")
    void 실행폴더_보존() {
        assertThat(path.canonicalize("/logs/run-a/TEST-0001/SideLogger/SIDEA_20300101_00.jsonl"))
                .hasValue("run-a/TEST-0001/SideLogger/SIDEA_20300101_00.jsonl");
        assertThat(new SourcePath("/logs/").canonicalize("/logs/run-b/x.jsonl")).hasValue("run-b/x.jsonl");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "/other/run-a/TEST-0001/SideLogger/SIDEA_20300101_00.jsonl",
            "/logs2/run-a/x.jsonl",
            "/logs/x.jsonl",
            "/logs/",
            "/logs",
            "logs/run-a/x.jsonl",
            "/logs/run-a/../etc/passwd",
            "/logs/../run-a/x.jsonl",
            "/logs/run-a/./x.jsonl",
            "/logs/run-a//x.jsonl",
            "/logs/run-a/x.jsonl/",
            "/logs/run-a\\x.jsonl",
            ""})
    @DisplayName("허용 root 밖 · 경로 조작 · 실행 폴더 없는 경로는 거절한다")
    void 거절(String source) {
        assertThat(path.canonicalize(source)).isEmpty();
    }

    @Test
    @DisplayName("9개 파일 유형의 계열과 종류를 경로에서 뽑는다")
    void 분류() {
        for (String t : new String[]{"MAIN_A", "MAIN_B", "MAIN_C", "MAIN_D"}) {
            assertThat(SourcePath.classify("r/TEST-0001/MainLogger/" + t + "/20300101_00_" + t + ".jsonl"))
                    .isEqualTo(new SourcePath.Classification("MainLogger", t));
        }
        for (String t : new String[]{"SIDEA", "SIDEB", "SIDEC", "SIDED", "SIDEE"}) {
            assertThat(SourcePath.classify("r/TEST-0001/SideLogger/" + t + "_20300101_00.jsonl"))
                    .isEqualTo(new SourcePath.Classification("SideLogger", t));
        }
    }

    @Test
    @DisplayName("모르는 구조는 거절하지 않고 UNKNOWN으로 둔다")
    void 미지_구조() {
        assertThat(SourcePath.classify("r/TEST-0001/NewLogger/a.jsonl"))
                .isEqualTo(new SourcePath.Classification("NewLogger", "UNKNOWN"));
        assertThat(SourcePath.classify("r/a.jsonl")).isEqualTo(new SourcePath.Classification("UNKNOWN", "UNKNOWN"));
        assertThat(SourcePath.classify("r/TEST-0001/MainLogger/MAIN_D/20300101_00_MAIN_A.jsonl").type())
                .isEqualTo("UNKNOWN");
    }
}
