package ssafy.a508.logcollector.live;

import java.nio.charset.StandardCharsets;

/**
 * 연결에 보낼 SSE 메시지 하나. 허브가 한 번 직렬화해 모든 연결 큐에 같은 객체를 넣는다.
 * {@link #sse()}는 전송할 SSE 바이트 전체({@code event:<이름>\ndata:<json>\n\n}, UTF-8)를 만들 때 한 번만 만든 것이다.
 * 연결마다 문자열을 다시 인코딩하지 않으려고 둔다. 모양은 Spring {@code SseEmitter.event().name(n).data(json)}이 쓰던 것과 같다.
 *
 * @param event SSE 이벤트 이름 = 메시지 type(delta · heartbeat · resync-required)
 * @param json  data 한 줄
 * @param sse   전송 바이트(읽기 전용으로 다룬다)
 */
public record LiveFrame(String event, String json, byte[] sse) {

    public LiveFrame(String event, String json) {
        this(event, json, encode(event, json));
    }

    private static byte[] encode(String event, String json) {
        return ("event:" + event + "\ndata:" + json + "\n\n").getBytes(StandardCharsets.UTF_8);
    }
}
