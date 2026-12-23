package ssafy.a508.logcollector.ingest;

import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 에이전트가 보낸 파일 경로를 멱등키에 쓰는 source로 정리하고, 경로에서 파일 계열 · 종류를 뽑는다.
 *
 * <p>source = mount root 아래 상대 경로({@code <실행폴더>/<장비>/...}). 실행 폴더를 남겨 두어서, 다른 실행이
 * 같은 이름의 파일을 새로 만들어도 offset이 겹치지 않는다. host/container 경로 차이도 여기서 지운다.
 */
public final class SourcePath {

    /** {@code <계열>/<종류>_20261019_15.jsonl} 처럼 파일 이름 앞부분이 종류. */
    private static final Pattern PREFIX_FILE = Pattern.compile("^([A-Z][A-Z0-9_]*?)_\\d{8}_\\d{2}\\.jsonl$");
    /** {@code <계열>/<종류>/20261019_15_<종류>.jsonl} 처럼 폴더 이름이 종류. */
    private static final Pattern FOLDER_FILE = Pattern.compile("^\\d{8}_\\d{2}_([A-Z][A-Z0-9_]*)\\.jsonl$");

    public static final String UNKNOWN = "UNKNOWN";

    private final String root;

    public SourcePath(String root) {
        String r = root.endsWith("/") ? root.substring(0, root.length() - 1) : root;
        if (!r.startsWith("/") || r.length() < 2) {
            throw new IllegalArgumentException("source root must be an absolute container path");
        }
        this.root = r;
    }

    /** 허용 root 밖 · 경로 조작 · 실행 폴더 없는 경로는 비어 있는 결과. */
    public Optional<String> canonicalize(String source) {
        if (source == null || source.indexOf('\\') >= 0 || source.indexOf('\0') >= 0) {
            return Optional.empty();
        }
        if (!source.startsWith(root + "/")) {
            return Optional.empty();
        }
        String relative = source.substring(root.length() + 1);
        String[] segments = relative.split("/", -1);
        if (segments.length < 2) {
            return Optional.empty();
        }
        for (String s : segments) {
            if (s.isEmpty() || s.equals(".") || s.equals("..")) {
                return Optional.empty();
            }
        }
        return Optional.of(relative);
    }

    /**
     * {@code <실행폴더>/<장비>/<계열>/...} 구조에서 계열과 파일 종류. 모르는 구조는 UNKNOWN(거절하지 않음).
     * 계열 폴더 이름은 보지 않고 깊이와 파일 이름 모양으로 가른다(실제 폴더 이름을 코드에 두지 않는다).
     */
    public static Classification classify(String relativeSource) {
        String[] s = relativeSource.split("/");
        if (s.length == 5) {
            Matcher m = FOLDER_FILE.matcher(s[4]);
            if (m.matches() && m.group(1).equals(s[3])) {
                return new Classification(s[2], s[3]);
            }
        }
        if (s.length == 4) {
            Matcher m = PREFIX_FILE.matcher(s[3]);
            if (m.matches()) {
                return new Classification(s[2], m.group(1));
            }
        }
        return new Classification(s.length >= 4 ? s[2] : UNKNOWN, UNKNOWN);
    }

    public record Classification(String family, String type) {
    }
}
