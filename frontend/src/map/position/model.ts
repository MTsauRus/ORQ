// 차량 위치 데이터 구조(DSH-514). 로그 → 위치 계산(estimator)과 화면(2D · 3D)이 이 모양으로 주고받는다.
// 좌표 계산은 railMapIndex의 nodeById · pointOnLink를 그대로 쓴다. 런타임 import는 같은 폴더 · 상위 순수 모듈만(Node 검사 스크립트).
import { pointOnLink, type RailMapIndex } from '../railMapIndex.ts'
import type { ControlState } from '../../devices/controlState.ts'

/**
 * 위치의 근거.
 * - observed: 차량이 그 시각에 그 자리에 있었다고 차량 로그가 말함(상태 송신의 현재 노드 · 링크별 통과 · 통과 대기/허가 · 도착 등).
 *   다음 관측 전까지 그 자리에 머문 것으로 보여 줄 때도 observed다(observedAt이 관측 시각).
 * - commanded: 가라고 지시받은 곳(주행 명령 · 경로 · 상태 송신의 목적 노드). 실제 위치로 쓰지 않는다
 * - estimated: 두 관측 사이를 레일 경로와 시간으로 보간한 화면용 위치(속도 일정 가정)
 */
export type PositionKind = 'observed' | 'commanded' | 'estimated'

/** 이동 상태. 근거가 없으면 unknown(정상으로 가정하지 않는다) */
export type MotionState = 'moving' | 'stopped' | 'waiting' | 'offline' | 'unknown'

/** 맵 위 자리. 노드 위이거나, 링크 출발 노드에서 offset(mm)만큼 간 곳. */
export type MapPlace = { node: number } | { link: number; offset: number }

/** 두 관측 사이 경로를 어떻게 정했는지. */
export type RouteSource =
  | 'same' // 같은 자리 또는 같은 링크 안
  | 'direct-link' // 두 노드를 잇는 링크가 하나뿐(맵 그대로)
  | 'log-path' // 로그의 경로(MOT/ROUTE_PLAN)에 두 노드가 순서대로 있음
  | 'graph-shortest' // 방향 그래프 최단 경로(로그에 근거 없음 — 추정)

/** 경로를 정하지 못한 이유. 이때는 보간하지 않고 마지막 관측 자리에 둔다. */
export type RouteIssue =
  | 'ambiguous' // 길이가 거의 같은 경로가 둘 이상
  | 'unreachable' // 방향 그래프로 갈 수 없음
  | 'too-far' // 시간 안에 갈 수 없는 거리
  | 'gap' // 두 관측 사이 시간이 너무 길어 보간하지 않음

// 시각은 모두 UTC epoch ms(숫자) — 재생 프레임마다 차량 수백 대를 계산하므로 문자열로 바꾸지 않는다. 표시할 때 바꾼다.

export interface PositionEstimate {
  /** 보간에 쓴 앞 · 뒤 관측 시각 */
  fromAt: number
  toAt: number
  routeSource: RouteSource
  /** 지나는 링크 번호(순서대로) */
  routeLinks: number[]
  /** 두 관측 사이 경로 길이(mm) */
  distance: number
  /** 경로 위 진행률 0..1 (시간 비례 — 속도 일정 가정) */
  fraction: number
}

export interface VehiclePosition {
  /** 로그의 장비 ID(deviceId) */
  vehicleId: string
  kind: PositionKind
  place: MapPlace
  /** 이 위치를 계산한 재생 시각 */
  at: number
  /** 마지막 관측 시각 */
  observedAt: number
  /** 마지막으로 이 차량의 로그가 들어온 시각 */
  lastHeardAt?: number
  state: MotionState
  /** 진행 방향을 정할 링크(지금 있는 링크 또는 다음 링크) */
  headingLink?: number
  /** 상태 송신의 다음 노드(관측 시점 기준) */
  nextNode?: number
  /** 명령상 목적지(주행 명령 · 상태 송신의 목적 노드) — 실제 위치 아님 */
  commanded?: { node: number; at: number; source: 'go' | 'status-dest' | 'path' }
  /** 구간 대기 중이면 대기 이유와 막고 있는 차량 */
  waiting?: { by: string; holder?: string; zcu?: string }
  /** 마지막 상태 송신의 속도(mm/s, 관측값) */
  velocity?: number
  estimate?: PositionEstimate
  /** 경로를 정하지 못해 마지막 관측 자리에 둔 이유 */
  issue?: RouteIssue
  /** DSH-524 관제 상태(장비 상태 API — 이상 · 정상 · 무수신, 모르면 unknown). 있으면 지도가 그 색으로 그린다. 위치 계산과 무관한 화면 표시용 */
  control?: ControlState | 'unknown'
}

export interface ResolvedPoint {
  x: number
  y: number
  /** 좌표 자체가 추정인지(곡선 링크 — 화면은 양 끝 직선 위, 실제 궤적과 다름 · 범위 밖 offset) */
  geometryEstimated: boolean
}

/**
 * 차량 모양의 방향으로 쓸 링크 ID(DSH-524). 진행 방향 링크가 있으면 그것, 없으면(정지 · 첫 위치) 지금 서 있는 링크,
 * 노드 위면 그 노드로 들어오는 레일(없으면 나가는 레일). 레일은 한 방향이라 이 링크 방향이 차량이 향한 쪽이다. 고를 링크가 없으면 undefined.
 */
export function displayLinkOf(index: RailMapIndex, p: Pick<VehiclePosition, 'headingLink' | 'place'>): number | undefined {
  if (p.headingLink !== undefined && index.linkById.has(p.headingLink)) return p.headingLink
  if ('link' in p.place) return index.linkById.has(p.place.link) ? p.place.link : undefined
  const ls = index.linksTo.get(p.place.node) ?? index.linksFrom.get(p.place.node)
  return ls && ls.length ? ls[0].id : undefined
}

/** 맵 자리를 좌표(mm)로. 맵에 없는 노드 · 링크면 null(로그와 맵이 어긋난 것이므로 그리지 않는다). */
export function resolvePlace(index: RailMapIndex, place: MapPlace): ResolvedPoint | null {
  if ('node' in place) {
    const n = index.nodeById.get(place.node)
    return n ? { x: n.x, y: n.y, geometryEstimated: false } : null
  }
  const p = pointOnLink(index, place.link, place.offset)
  return p ? { x: p.x, y: p.y, geometryEstimated: p.estimated } : null
}
