package ssafy.a508.logcollector.ingest;

import java.io.InputStream;
import java.util.List;

/** 비압축 본문(SRV-211). 받은 스트림을 그대로 돌려준다. {@code Content-Encoding}이 없거나 빈 값이어도 이것을 쓴다. */
public final class IdentityBodyDecoder implements RequestBodyDecoder {

    @Override
    public List<String> headerValues() {
        return List.of("identity");
    }

    @Override
    public String tag() {
        return "identity";
    }

    @Override
    public boolean transforms() {
        return false;
    }

    @Override
    public InputStream decode(InputStream wire) {
        return wire;
    }
}
