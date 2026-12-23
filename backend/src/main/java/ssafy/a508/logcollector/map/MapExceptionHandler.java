package ssafy.a508.logcollector.map;

import org.springframework.http.CacheControl;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

/**
 * 맵 API 오류. 형식은 다른 조회 API와 같은 {@code {"error": 코드, "message": 설명}}이고,
 * 공용 {@code ApiExceptionHandler}를 고치지 않도록 맵 컨트롤러에만 건다.
 */
@RestControllerAdvice(assignableTypes = MapController.class)
class MapExceptionHandler {

    @ExceptionHandler(MapUnavailableException.class)
    ResponseEntity<MapError> unavailable(MapUnavailableException e) {
        HttpStatus status = "MAP_NOT_CONFIGURED".equals(e.code()) ? HttpStatus.NOT_FOUND : HttpStatus.SERVICE_UNAVAILABLE;
        return ResponseEntity.status(status).contentType(MediaType.APPLICATION_JSON)
                .cacheControl(CacheControl.noStore())
                .body(new MapError(e.code(), e.getMessage()));
    }

    record MapError(String error, String message) {
    }
}
