package ssafy.a508.logcollector.map;

import org.springframework.http.CacheControl;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import ssafy.a508.logcollector.role.ApiRole;

/**
 * 레일 맵 조회(DSH-514). 응답은 대외비 맵 내용이므로 브라우저 · 프록시가 저장하지 않게 {@code no-store}로 보낸다.
 * 인증은 다른 조회 API와 같이 없다 — 사내망 · 루프백 노출을 전제로 한다(result 문서 참고).
 */
@RestController
@ApiRole
@RequestMapping("/api/v1/map")
public class MapController {

    private final MapService service;

    public MapController(MapService service) {
        this.service = service;
    }

    @GetMapping
    public ResponseEntity<RailMap> get() {
        return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(service.current());
    }
}
