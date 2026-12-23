package ssafy.a508.logcollector.ingest;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayInputStream;
import java.io.InputStream;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** SRV-211 비압축 구현체 단독. */
class IdentityBodyDecoderTest {

    private final IdentityBodyDecoder decoder = new IdentityBodyDecoder();

    @Test
    @DisplayName("identity를 받고, 메트릭 태그는 identity, 해석하지 않는 구현체다")
    void 계약() {
        assertThat(decoder.headerValues()).containsExactly("identity");
        assertThat(decoder.tag()).isEqualTo("identity");
        assertThat(decoder.transforms()).isFalse();
    }

    @Test
    @DisplayName("받은 스트림을 감싸지 않고 그대로 돌려준다")
    void 그대로() {
        InputStream wire = new ByteArrayInputStream(new byte[] {1, 2, 3});
        assertThat(decoder.decode(wire)).isSameAs(wire);
    }
}
