package ssafy.a508.logcollector.live;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.web.servlet.mvc.method.annotation.ResponseBodyEmitter.DataWithMediaType;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/** 미리 만든 SSE 바이트가 예전 SseEmitter 전송과 같은 모양인지. */
class LiveFrameTest {

    @Test
    @DisplayName("sse()는 SseEmitter.event().name(n).data(json, TEXT_PLAIN)이 쓰던 바이트와 같다")
    void same_bytes_as_sse_emitter() {
        String json = "{\"type\":\"delta\",\"streamId\":\"live-0a1b2c3d-20300101T000000Z\",\"streamSeq\":7,"
                + "\"serverTime\":1900000000000,\"events\":[{\"deviceId\":\"OHT-0001\",\"by\":\"한글\"}]}";
        StringBuilder old = new StringBuilder();
        for (DataWithMediaType part : SseEmitter.event().name("delta").data(json, MediaType.TEXT_PLAIN).build()) {
            old.append(part.getData());
        }
        LiveFrame frame = new LiveFrame("delta", json);
        assertThat(new String(frame.sse(), StandardCharsets.UTF_8)).isEqualTo(old.toString());
        assertThat(frame.sse()).isEqualTo(old.toString().getBytes(StandardCharsets.UTF_8));
    }
}
