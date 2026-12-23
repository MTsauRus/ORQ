package ssafy.a508.logcollector.map;

import org.springframework.http.CacheControl;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import ssafy.a508.logcollector.role.ApiRole;

/**
 * DSH-531 3D 견학 모드 맵 조회. 레일 맵과 같이 대외비 맵 내용이라 {@code no-store}. 파일 바이트를 그대로 내려준다(gzip 은 서버 압축 설정).
 * 오류 형식은 레일 맵 API 와 같은 {@code {"error", "message"}}: MAP3D_NOT_CONFIGURED 404 · MAP3D_STALE 409 · 그 밖 503.
 * 레일 맵 자체가 없으면 그 오류(MAP_NOT_CONFIGURED 404 등)를 그대로 준다.
 */
@RestController
@ApiRole
@RequestMapping("/api/v1/map3d")
public class Map3dController {

    private final Map3dService service;

    public Map3dController(Map3dService service) {
        this.service = service;
    }

    @GetMapping(produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<byte[]> get() {
        return ResponseEntity.ok().cacheControl(CacheControl.noStore()).contentType(MediaType.APPLICATION_JSON).body(service.current());
    }

    @ExceptionHandler(MapUnavailableException.class)
    ResponseEntity<MapExceptionHandler.MapError> unavailable(MapUnavailableException e) {
        HttpStatus status = switch (e.code()) {
            case "MAP3D_NOT_CONFIGURED", "MAP_NOT_CONFIGURED" -> HttpStatus.NOT_FOUND;
            case "MAP3D_STALE" -> HttpStatus.CONFLICT;
            default -> HttpStatus.SERVICE_UNAVAILABLE;
        };
        return ResponseEntity.status(status).contentType(MediaType.APPLICATION_JSON).cacheControl(CacheControl.noStore())
                .body(new MapExceptionHandler.MapError(e.code(), e.getMessage()));
    }
}
