// DSH-523 상단 현황 '운행 중 · 대기 중': 실시간 위치(DSH-514 계산기)의 차량 상태를 센다. 런타임 import 없음(Node 시험).
// 운행 중 = 주행, 대기 중 = 정지 + 구간 대기(style.ts의 dsh505 대응과 같다). 무수신 · 근거 없음은 어느 쪽에도 넣지 않는다.
import type { MotionState } from './model.ts'
import type { ControlState } from '../../devices/controlState.ts'
import { liveControl } from './style.ts'

export type MotionCounts = Record<MotionState, number>

export function countMotion(states: Iterable<{ state: MotionState }>): MotionCounts {
  const c: MotionCounts = { moving: 0, stopped: 0, waiting: 0, offline: 0, unknown: 0 }
  for (const p of states) c[p.state]++
  return c
}

/** 상단 칸에 보일 값. 연결이 없거나 아직 위치를 못 냈으면 숫자를 지어내지 않는다(null = '—') */
export interface MotionStripView {
  running: number | null
  idle: number | null
  /** 칸 툴팁 */
  title: string
}

export interface MotionSource {
  /** 실시간 연결(전체 관제 화면이 연다)이 있는가 */
  session: boolean
  /** 연결 상태 이름(표시용) */
  feedLabel?: string
  /** 첫 상태(Snapshot)를 받았는가 — 연결 전 · 연결 중 · 처음 상태 받는 중이면 false(0대가 아니라 아직 모름) */
  ready?: boolean
  /** 수신 모듈이 아는 차량 수 */
  vehicles?: number
  /** 지금 위치를 낸 차량들의 상태 */
  states?: Iterable<{ state: MotionState }>
}

export function motionStripView(src: MotionSource): MotionStripView {
  if (!src.session) return { running: null, idle: null, title: '전체 관제 화면에서 실시간 위치로 셉니다(다른 화면으로 옮기면 잠시 뒤 연결이 닫혀 표시하지 않음)' }
  const c = countMotion(src.states ?? [])
  const shown = c.moving + c.stopped + c.waiting + c.offline + c.unknown
  const vehicles = src.vehicles ?? shown
  // 첫 상태를 아직 못 받았으면 차량 수를 모른다 — 0대로 보이지 않게
  if (src.ready === false && shown === 0)
    return { running: null, idle: null, title: `실시간 위치 준비 중(${src.feedLabel ?? '연결 중'})` }
  // 차량은 받았는데 아직 위치를 하나도 못 냈다(첫 표시 지연 추정 · 연결 중) — 0대로 보이지 않게
  if (shown === 0 && vehicles > 0)
    return { running: null, idle: null, title: `실시간 위치 준비 중(${src.feedLabel ?? '연결 중'}) — 차량 ${vehicles}대 수신` }
  const idle = c.stopped + c.waiting
  return {
    running: c.moving,
    idle,
    title: `실시간 위치 기준(${src.feedLabel ?? ''}) · 운행 중 = 주행 ${c.moving} · 대기 중 = 정지 ${c.stopped} + 구간 대기 ${c.waiting}` +
      ` · 무수신 ${c.offline} · 상태 근거 없음 ${c.unknown}(둘은 세지 않음) · 위치는 표시 지연만큼 늦은 시각 기준`,
  }
}

/** 지도가 받는 장비별 색(devices/controlState.mapControls): 목록에 있는 장비 전부 — 판정이 없으면 unknown */
export type MapControls = ReadonlyMap<string, ControlState | 'unknown'>

/**
 * FIX-1112 장비 상태 목록에 없는 차량은 지도에서 뺀다(서버가 5분 넘게 조용한 장비를 목록에서 빼는데 실시간 위치에는 남아 회색으로 보였다).
 * states 가 없으면(전체 관제 밖 · 장비 상태를 아직 못 받음) 그대로. keepId(상세로 고른 차량)는 목록에 없어도 남긴다.
 * 뺄 것이 없으면 받은 배열을 그대로 돌려준다(프레임마다 새 배열을 만들지 않게).
 */
export function listedOnly<T extends { vehicleId: string }>(positions: readonly T[], states: MapControls | null, keepId: string | null = null): readonly T[] {
  if (!states) return positions
  const listed = (p: T) => states.has(p.vehicleId) || p.vehicleId === keepId
  return positions.every(listed) ? positions : positions.filter(listed)
}

/** DSH-524 지도 OHT 색: 관제 상태를 붙인다(목록에 없는 장비는 unknown). states 가 없으면 그대로 — 운행 상태 색 */
export function withControl<T extends { vehicleId: string; control?: ControlState | 'unknown' }>(
  positions: readonly T[],
  states: MapControls | null,
): readonly T[] {
  if (!states) return positions
  return positions.map((p) => ({ ...p, control: states.get(p.vehicleId) ?? 'unknown' }))
}

/**
 * DSH-529 지도 프레임 루프용 withControl: 같은 색을 붙이되 객체를 복사하지 않고 그 자리에 쓴다(초당 60번 × 5,000대 객체 복사를 없앰).
 * positions 는 위치 계산기가 그 시각에 새로 만든 목록이어야 한다(liveSession.positions — 시각마다 새 객체). 모든 차량에 매번 다시 쓰므로
 * 같은 목록을 두 화면(전체 지도 · 상세 확대)이 같은 프레임에 불러도 결과가 같다.
 */
export function applyControl<T extends { vehicleId: string; control?: ControlState | 'unknown' }>(
  positions: readonly T[],
  states: MapControls | null,
): readonly T[] {
  if (!states) return positions
  for (const p of positions) (p as { control?: ControlState | 'unknown' }).control = states.get(p.vehicleId) ?? 'unknown'
  return positions
}

/** DSH-524 지도 상태 필터: 이 장비들만(ids null 이면 그대로). keepId(상세로 고른 차량)는 집합에 없어도 남긴다 */
export function filterByIds<T extends { vehicleId: string }>(positions: readonly T[], ids: ReadonlySet<string> | null, keepId: string | null = null): readonly T[] {
  if (ids === null) return positions
  return positions.filter((p) => ids.has(p.vehicleId) || p.vehicleId === keepId)
}

/**
 * 전체 관제 상태 필터: 지도에 보이는 색(liveControl — 주행 · 구간 대기는 실시간 위치로 바로)과 같은 기준으로 거른다.
 * 서버 관제 상태(5초 주기)로 거르면 출발 · 정지한 차량이 필터와 다른 색으로 남아 섞여 보인다. state null 이면 그대로, keepId(상세로 고른 차량)는 남긴다
 */
export function filterByControl<T extends { vehicleId: string; state: MotionState; control?: ControlState | 'unknown' }>(
  positions: readonly T[],
  state: ControlState | null,
  keepId: string | null = null,
): readonly T[] {
  if (state === null) return positions
  return positions.filter((p) => p.vehicleId === keepId || (p.control !== undefined && liveControl(p.control, p.state) === state))
}
