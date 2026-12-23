package ssafy.a508.logcollector.map;

import java.time.Instant;
import java.util.List;

/**
 * 2D · 3D 화면이 같이 쓰는 레일 맵(DSH-514). 현장 파일 형식과 상관없이 이 모양으로 내려준다.
 *
 * <p>길이 · 좌표 단위는 모두 mm이고 좌표계는 원본 맵 그대로(X · Y 평면). 높이(Z)는 원본에 없어 넣지 않는다.
 * 원본에 없어서 정한 것은 {@link #assumptions}에, 읽으면서 건너뛰거나 고친 것은 {@link #warnings}에 적는다.
 * 응답에는 맵 값이 그대로 들어 있으므로 대외비로 다룬다(로그 · 오류 메시지에 값을 넣지 않는다).
 */
public record RailMap(
        int schemaVersion,
        String unit,
        Source source,
        Bounds bounds,
        IdRules idRules,
        List<Node> nodes,
        List<Link> links,
        List<Bay> bays,
        List<Equipment> equipment,
        List<Port> ports,
        List<Zcu> zcus,
        List<VehicleType> vehicleTypes,
        List<String> assumptions,
        List<Warning> warnings) {

    public static final int SCHEMA_VERSION = 1;
    public static final String UNIT = "mm";

    /**
     * 어떤 파일을 어떤 변환기로 읽었는지. 서버의 파일 경로는 내려주지 않는다.
     *
     * @param sha256 파일 내용 해시 앞 16자리(같은 맵인지 비교용)
     */
    public record Source(String format, String converter, String fileName, long fileBytes, Instant modifiedAt,
                         String sha256, Instant loadedAt) {
    }

    public record Bounds(double minX, double minY, double maxX, double maxY) {
    }

    /** 로그의 노드 · 링크 번호를 맵에서 매기는 규칙(사람이 읽는 설명). */
    public record IdRules(String node, String link) {
    }

    /**
     * @param id      로그의 노드 번호
     * @param zcuRole stop · reset · none (ZCU 구간 진입 대기 · 해제 지점)
     */
    public record Node(int id, String name, double x, double y, String zcu, String zcuRole) {
    }

    /**
     * @param id     로그의 링크 번호
     * @param from   출발 노드 번호
     * @param to     도착 노드 번호
     * @param length 두 노드 사이 직선 거리(mm, 반올림, 최소 1). 곡선은 실제 궤적보다 짧다
     * @param curve  원본의 곡선 표시. 곡선 형상(반지름 · 중심)은 원본에 없어 정하지 않는다
     */
    public record Link(int id, String name, int from, int to, String bay, int length, boolean curve) {
    }

    /**
     * @param kind   intrabay · interbay (원본 TYPE을 소문자로)
     * @param bounds 그 베이 레일 노드들의 경계. 레일이 없으면 null
     */
    public record Bay(String id, String kind, List<String> neighbors, Bounds bounds) {
    }

    /** 설비 기준점과 크기(mm). 기준점이 중심인지 모서리인지는 원본에 없다(assumptions 참고). */
    public record Equipment(String id, String toolGroup, String bay, double x, double y, double width,
                            double height) {
    }

    /**
     * @param equipment 연결 설비. 없으면 null
     * @param link      포트가 붙은 링크 번호
     * @param distance  원본 거리(mm)
     * @param x         링크 출발 노드에서 distance만큼 간 직선 위 위치
     * @param basis     straight(직선 링크 위, 거리 기준만 가정) · curve-chord(곡선을 직선으로 근사한 추정) ·
     *                  clamped(거리가 링크 길이를 넘어 끝점으로 자름)
     * @param estimated basis가 straight가 아니면 true
     */
    public record Port(String id, String type, String equipment, int link, double distance, double x, double y,
                       String basis, boolean estimated) {
    }

    public record Zcu(String id, List<Integer> nodes, List<Integer> stopNodes, List<Integer> resetNodes) {
    }

    /** 차량 종류(크기 · 속도는 원본 숫자 그대로, mm · mm/s 추정). 3D 차량 크기에 쓴다. */
    public record VehicleType(String id, Double size, Double maxSpeed, Double acceleration, Double deceleration,
                              Double minDistance) {
    }

    /**
     * @param code  SKIPPED_PORT 등 기계가 읽는 코드
     * @param row   엑셀 행 번호(없으면 null)
     * @param count 같은 종류가 몇 건인지(행마다 하나씩 쓰지 않을 때)
     */
    public record Warning(String code, String sheet, Integer row, int count, String message) {
    }
}
