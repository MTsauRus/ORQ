package ssafy.a508.logcollector.ingest;

import java.io.IOException;
import java.io.InputStream;
import java.util.List;

/**
 * 요청 본문 해석 방식 하나(SRV-211). 받은 바이트 스트림을 NDJSON 스트림으로 바꾸는 일만 한다.
 *
 * <p>전송 바이트 세기 · 해제 후 상한 · 유입 예약 · 413은 {@link RequestBodyReader}가 모든 구현체에 똑같이 건다.
 * 구현체가 상한을 건너뛰는 길이 생기지 않게 구현체 안에서는 상한을 다루지 않는다.
 */
public interface RequestBodyDecoder {

    /** 받아들이는 {@code Content-Encoding} 값(소문자). 예: {@code gzip}, {@code x-gzip}. */
    List<String> headerValues();

    /** 메트릭 {@code encoding} 태그 값. SRV-201 측정과 비교할 수 있게 {@code identity}·{@code gzip}을 유지한다. */
    String tag();

    /**
     * 받은 바이트를 다른 바이트로 바꾸는가. 바꾸면 결과에 해제 후 상한(413 {@code INFLATED_TOO_LARGE})을,
     * 아니면 전송 상한(413 {@code BODY_TOO_LARGE})을 건다.
     */
    boolean transforms();

    /**
     * 받은 스트림을 해석된 스트림으로 감싼다. 형식이 틀리면 만들 때나 읽는 도중에 400 {@code MALFORMED_ENCODING}
     * ({@link IngestRejectedException})을 던진다. 메시지에 본문 내용을 넣지 않는다.
     */
    InputStream decode(InputStream wire) throws IOException;
}
