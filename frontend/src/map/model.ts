// DSH-514 레일 맵 공통 모델. 백엔드 GET /api/v1/map 응답(RailMap.java)과 같은 모양이며 2D · 3D가 같이 쓴다.
// 길이 · 좌표 단위는 모두 mm, 좌표계는 원본 맵의 X · Y 평면(높이 없음). 응답은 대외비 맵 내용이다 — 로그 · 캡처로 남기지 않는다.

export const RAIL_MAP_SCHEMA_VERSION = 1

export interface MapBounds {
  minX: number
  minY: number
  maxX: number
  maxY: number
}

export interface MapSource {
  /** 변환기 형식(예: smat2022) */
  format: string
  /** 변환기 이름@버전 */
  converter: string
  fileName: string
  fileBytes: number
  /** UTC ISO 8601 */
  modifiedAt: string
  /** 파일 내용 해시 앞 16자리 — 같은 맵인지 비교용 */
  sha256: string
  loadedAt: string
}

export type ZcuRole = 'stop' | 'reset' | 'none'

export interface MapNode {
  /** 로그의 노드 번호 */
  id: number
  name: string
  x: number
  y: number
  zcu: string | null
  zcuRole: ZcuRole
}

export interface MapLink {
  /** 로그의 링크 번호 */
  id: number
  name: string
  from: number
  to: number
  bay: string | null
  /** 두 노드 사이 직선 거리(mm). 곡선은 실제 궤적보다 짧다 */
  length: number
  /** 곡선 표시만 있고 형상(반지름 · 중심)은 없다. 그릴 때 형상을 정하면 그건 화면의 추정이다 */
  curve: boolean
}

export interface MapBay {
  id: string
  /** intrabay · interbay · unknown(Bay 시트에 없던 베이) */
  kind: string
  neighbors: string[]
  /** 그 베이 레일 노드들의 경계. 레일이 없으면 null */
  bounds: MapBounds | null
}

export interface MapEquipment {
  id: string
  toolGroup: string | null
  bay: string | null
  /** 기준점(중심 · 모서리)은 원본에 정의가 없다 */
  x: number
  y: number
  width: number
  height: number
}

/** straight = 직선 링크 위(거리 기준만 가정), curve-chord = 곡선을 직선으로 근사, clamped = 거리가 링크를 넘어 끝점으로 자름 */
export type PortBasis = 'straight' | 'curve-chord' | 'clamped'

export interface MapPort {
  id: string
  type: string | null
  equipment: string | null
  link: number
  /** 원본 거리(mm, 링크 출발 노드 기준으로 해석) */
  distance: number
  x: number
  y: number
  basis: PortBasis
  /** basis가 straight가 아니면 true — 화면에서 추정 위치로 구분한다 */
  estimated: boolean
}

export interface MapZcu {
  id: string
  nodes: number[]
  stopNodes: number[]
  resetNodes: number[]
}

export interface MapVehicleType {
  id: string
  size: number | null
  maxSpeed: number | null
  acceleration: number | null
  deceleration: number | null
  minDistance: number | null
}

export interface MapWarning {
  code: string
  sheet: string
  row: number | null
  count: number
  message: string
}

export interface RailMap {
  schemaVersion: number
  unit: 'mm'
  source: MapSource
  bounds: MapBounds | null
  idRules: { node: string; link: string }
  nodes: MapNode[]
  links: MapLink[]
  bays: MapBay[]
  equipment: MapEquipment[]
  ports: MapPort[]
  zcus: MapZcu[]
  vehicleTypes: MapVehicleType[]
  /** 원본에 없어서 정한 것(화면 범례 · 도움말에 보여 준다) */
  assumptions: string[]
  /** 변환 때 건너뛰거나 고친 것(같은 종류는 건수로 묶임) */
  warnings: MapWarning[]
}
