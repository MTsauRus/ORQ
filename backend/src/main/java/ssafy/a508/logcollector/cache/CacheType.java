package ssafy.a508.logcollector.cache;

import java.lang.reflect.Type;
import java.util.Objects;
import java.util.function.ToLongFunction;

import tools.jackson.core.type.TypeReference;

/**
 * DSH-530 캐시에 담는 값의 Java 타입. 메모리 구현은 객체를 그대로 담아 이 정보를 쓰지 않는다(직렬화 비용 없음).
 * 나중에 Redis처럼 바이트로 담는 구현은 이 타입으로 Jackson 역직렬화한다({@code mapper.getTypeFactory().constructType(type())}).
 *
 * <p>제네릭 값(List · Map …)은 {@link #of(TypeReference)}로 만든다. 같은 키에는 늘 같은 타입을 쓴다.
 *
 * <p>크기가 크고 들쭉날쭉한 값은 {@link #weighedBy}로 추정 힙 바이트를 알려 준다. 메모리 구현은 그런 값을 바이트 상한
 * ({@code oht.cache.max-bytes}) 저장소에 담는다. 추정은 값을 만들 때 이미 아는 수로 싸게 해야 한다(다시 직렬화하지 않는다).
 */
public final class CacheType<T> {

    private final Type type;
    private final ToLongFunction<? super T> weigher;

    private CacheType(Type type, ToLongFunction<? super T> weigher) {
        this.type = Objects.requireNonNull(type, "type");
        this.weigher = weigher;
    }

    public static <T> CacheType<T> of(Class<T> type) {
        return new CacheType<>(type, null);
    }

    public static <T> CacheType<T> of(TypeReference<T> type) {
        return new CacheType<>(type.getType(), null);
    }

    /** 같은 타입에 추정 힙 바이트 계산을 붙인 것 */
    public CacheType<T> weighedBy(ToLongFunction<? super T> bytes) {
        return new CacheType<>(type, Objects.requireNonNull(bytes, "bytes"));
    }

    /** 역직렬화할 Java 타입(Class 또는 ParameterizedType) */
    public Type type() {
        return type;
    }

    /** 추정 힙 바이트 계산, 없으면 null(개수 상한 저장소) */
    public ToLongFunction<? super T> weigher() {
        return weigher;
    }

    @Override
    public String toString() {
        return "CacheType[" + type.getTypeName() + (weigher == null ? "" : ", weighed") + "]";
    }
}
