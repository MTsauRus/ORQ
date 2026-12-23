package ssafy.a508.logcollector.pipeline;

import java.util.Locale;

/**
 * 조회에서 노이즈를 어떻게 다룰지(BUF-304). include = 전부(기본, 기존 동작), exclude = 신호만, only = 노이즈만.
 * include = exclude + only이며 셋 다 저장된 행을 바꾸지 않는다.
 */
public enum NoiseFilter {
    INCLUDE, EXCLUDE, ONLY;

    public String value() {
        return name().toLowerCase(Locale.ROOT);
    }

    /** 대소문자를 구분해 include · exclude · only만 받는다. 그 밖의 값은 null. */
    public static NoiseFilter fromValue(String value) {
        for (NoiseFilter f : values()) {
            if (f.value().equals(value)) {
                return f;
            }
        }
        return null;
    }
}
