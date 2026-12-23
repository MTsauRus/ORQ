package ssafy.a508.logcollector.api;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.HttpMediaTypeNotSupportedException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import ssafy.a508.logcollector.ingest.IngestBusyException;
import ssafy.a508.logcollector.ingest.IngestRejectedException;
import ssafy.a508.logcollector.ingest.LogPublisher.PublishFailedException;
import ssafy.a508.logcollector.live.LiveUnavailableException;
import ssafy.a508.logcollector.store.StatsException;
import ssafy.a508.logcollector.store.StoreException;

/**
 * 오류 응답 형식 {@code {"error": 코드, "message": 설명}}. 메시지에 원문 내용을 넣지 않는다:
 * 에이전트(Fluent Bit)가 응답 body를 자기 로그에 그대로 찍는다.
 */
@RestControllerAdvice
public class ApiExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(ApiExceptionHandler.class);

    @ExceptionHandler(IngestRejectedException.class)
    ResponseEntity<ApiError> rejected(IngestRejectedException e) {
        return ResponseEntity.status(e.status()).body(new ApiError(e.code(), e.getMessage()));
    }

    /** 유입 상한 초과(SRV-201). Kafka 발행 전에 거절했으므로 재전송해도 중복이 생기지 않는다. */
    @ExceptionHandler(IngestBusyException.class)
    ResponseEntity<ApiError> busy(IngestBusyException e) {
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .header("Retry-After", "2")
                .body(new ApiError("INGEST_BUSY", e.getMessage()));
    }

    @ExceptionHandler(PublishFailedException.class)
    ResponseEntity<ApiError> kafka(PublishFailedException e) {
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .header("Retry-After", "5")
                .body(new ApiError("KAFKA_UNAVAILABLE", e.getMessage()));
    }

    @ExceptionHandler(BadQueryException.class)
    ResponseEntity<ApiError> badQuery(BadQueryException e) {
        return ResponseEntity.badRequest().contentType(MediaType.APPLICATION_JSON)
                .body(new ApiError("INVALID_QUERY", e.getMessage()));
    }

    @ExceptionHandler(HttpMessageNotReadableException.class)
    ResponseEntity<ApiError> invalidBody(HttpMessageNotReadableException e) {
        return ResponseEntity.badRequest().contentType(MediaType.APPLICATION_JSON)
                .body(new ApiError("INVALID_QUERY", "request body does not match the JSON search contract"));
    }

    @ExceptionHandler(LogNotFoundException.class)
    ResponseEntity<ApiError> notFound(LogNotFoundException e) {
        return ResponseEntity.status(HttpStatus.NOT_FOUND).body(new ApiError("LOG_NOT_FOUND", e.getMessage()));
    }

    @ExceptionHandler(StoreException.class)
    ResponseEntity<ApiError> store(StoreException e) {
        log.warn("store unavailable for query: {}", e.getMessage());
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .contentType(MediaType.APPLICATION_JSON)
                .body(new ApiError("STORE_UNAVAILABLE", e.getMessage()));
    }

    /** DSH-525 집계: 시간 초과 504 · 메모리 초과 · 동시 실행 상한 503. 근사값으로 대신하지 않는다. */
    @ExceptionHandler(StatsException.class)
    ResponseEntity<ApiError> stats(StatsException e) {
        log.warn("stats query rejected: {}", e.code());
        ResponseEntity.BodyBuilder b = ResponseEntity.status(e.status()).contentType(MediaType.APPLICATION_JSON);
        if ("STATS_BUSY".equals(e.code())) {
            b.header("Retry-After", "2");
        }
        return b.body(new ApiError(e.code(), e.getMessage()));
    }

    /** DSH-516 실시간 위치: 재생 중(LIVE_WARMING_UP) · 소비 중단(LIVE_UNAVAILABLE) · 연결/Snapshot 한도(LIVE_BUSY). */
    @ExceptionHandler(LiveUnavailableException.class)
    ResponseEntity<ApiError> live(LiveUnavailableException e) {
        ResponseEntity.BodyBuilder b = ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .contentType(MediaType.APPLICATION_JSON);
        if (e.retryAfterSeconds() > 0) {
            b.header("Retry-After", String.valueOf(e.retryAfterSeconds()));
        }
        return b.body(new ApiError(e.code(), e.getMessage()));
    }

    @ExceptionHandler(HttpMediaTypeNotSupportedException.class)
    ResponseEntity<ApiError> mediaType(HttpMediaTypeNotSupportedException e) {
        return ResponseEntity.status(HttpStatus.UNSUPPORTED_MEDIA_TYPE)
                .body(new ApiError("UNSUPPORTED_MEDIA_TYPE", "Content-Type is not supported for this endpoint"));
    }

    record ApiError(String error, String message) {
    }
}
