// 이벤트 → 차량별 관측 시점 목록(DSH-514). 화면과 무관한 순수 계산이라 2D · 3D · 조회 API 출처가 같이 쓴다.
// 관측(anchor)만 위치의 근거가 되고, 명령(주행 명령 · 경로 · 목적 노드)은 따로 보관해 정보로만 쓴다.
import { linkKey, type RailMapIndex } from '../railMapIndex.ts'
import type { MapPlace } from './model.ts'
import type { PositionEvent } from './normalize.ts'
import { routeBetween, type Route, type RouteFailure } from './route.ts'

export type AnchorSource = 'status' | 'status-remain' | 'through' | 'arrival' | 'find-node'

/** 관측 하나: 그 시각에 그 자리에 있었다. */
export interface Anchor {
  t: number
  place: MapPlace
  source: AnchorSource
  /** 상태 송신일 때 함께 온 값 */
  vel?: number | null
  next?: number | null
}

/** 상태 구간: 통과 대기(시작 ~ 허가) · 일시정지(시작 ~ 끝). end가 없으면 아직 진행 중 */
export interface StateSpan {
  start: number
  end: number | null
  kind: 'pass-wait' | 'pause'
  /** 통과 대기: 기다리는 노드 · 이유 · 구간을 잡은 차량 */
  node?: number
  by?: string
  holder?: string
  zcu?: string
  reason?: string
}

export interface CommandRecord {
  t: number
  node: number
  source: 'go' | 'status-dest' | 'path'
}

export interface VehicleTimeline {
  vehicleId: string
  anchors: Anchor[]
  /** routes[i] = anchors[i-1] → anchors[i] 경로(routes[0]은 없음) */
  routes: (Route | RouteFailure | null)[]
  /** lastStatus[i] = anchors[0..i] 중 마지막 상태 송신 관측의 위치(없으면 -1) */
  lastStatus: number[]
  /** 이 차량 로그가 들어온 시각(0.5초 간격으로 줄임) — 무수신 판단 */
  heard: number[]
  commands: CommandRecord[]
  /** 통과 대기 구간(시작 시각 순, 서로 겹치지 않음) */
  waits: StateSpan[]
  /** 일시정지 구간(시작 시각 순, 서로 겹치지 않음) */
  pauses: StateSpan[]
}

export interface TimelineSummary {
  vehicles: number
  events: number
  anchors: number
  /** 맵에 없는 노드 · 링크를 가리킨 이벤트 */
  unknownRefs: number
  /** 앞선 관측보다 뒤쪽(지나온 자리)을 가리킨 늦은 관측 — 빼고 계산 */
  staleDropped: number
  start: number
  end: number
}

/** 차량 최고 속도 가정(mm/s). 두 관측 사이 이보다 빨라야 갈 수 있는 경로는 'too-far' */
export const MAX_SPEED_MM_S = 6000
/** 속도 가정에 더하는 여유(mm) */
export const ROUTE_SLACK_MM = 3000
/** 늦게 온 관측이 이 거리 안쪽으로 뒤를 가리키면 지나온 자리로 보고 뺀다(mm) */
export const BACKTRACK_TOLERANCE_MM = 3000
/** 로그 경로(MOT/ROUTE_PLAN)는 이 시간 안의 것만 경로 근거로 쓴다 */
export const PATH_VALID_MS = 30 * 60_000

const NO_PATHS: readonly number[][] = []

export const maxRouteLength = (dtMs: number) => (Math.max(0, dtMs) / 1000) * MAX_SPEED_MM_S + ROUTE_SLACK_MM

function statusPlace(index: RailMapIndex, cur: number, next: number | null, remain: number | null): { place: MapPlace; source: AnchorSource } {
  if (next !== null && next !== cur && remain !== null) {
    const l = index.linkByEnds.get(linkKey(cur, next))
    // 남은 거리가 이 링크 길이 안이면 링크 위 자리(남은 거리의 기준이 다음 노드라는 해석 — 추정이 아닌 차량 보고값)
    if (l && remain >= 0 && remain <= l.length) return { place: { link: l.id, offset: l.length - remain }, source: 'status-remain' }
  }
  return { place: { node: cur }, source: 'status' }
}

/** 이벤트를 관측으로. 맵에 없는 번호면 null. */
function toAnchor(index: RailMapIndex, e: PositionEvent): Anchor | null | 'unknown' {
  const hasNode = (n: number) => index.nodeById.has(n)
  switch (e.k) {
    case 'status': {
      if (!hasNode(e.cur)) return 'unknown'
      const { place, source } = statusPlace(index, e.cur, e.next, e.remain)
      return { t: e.t, place, source, vel: e.vel, next: e.next }
    }
    case 'through': {
      const l = index.linkById.get(e.link)
      if (!l || l.from !== e.from || l.to !== e.to) return 'unknown'
      return { t: e.t, place: { node: e.to }, source: 'through' }
    }
    case 'arrival':
      return hasNode(e.node) ? { t: e.t, place: { node: e.node }, source: 'arrival' } : 'unknown'
    case 'at-node':
      return hasNode(e.node) ? { t: e.t, place: { node: e.node }, source: e.via } : 'unknown'
    default:
      return null
  }
}

/** 종류별로 마지막 구간만 열려 있을 수 있다(겹치지 않음). 같은 노드 대기가 이어지면 하나로. */
function updateSpans(tl: VehicleTimeline, e: PositionEvent & { k: 'pass-wait' | 'pass-ok' | 'pause' }) {
  const lastOpen = (list: StateSpan[]) => {
    const s = list[list.length - 1]
    return s && s.end === null ? s : undefined
  }
  if (e.k === 'pass-wait') {
    const s = lastOpen(tl.waits)
    if (s && s.node === e.node) {
      if (e.holder) s.holder = e.holder
      s.by = e.by
      return
    }
    if (s) s.end = e.t
    tl.waits.push({ start: e.t, end: null, kind: 'pass-wait', node: e.node, by: e.by, ...(e.holder ? { holder: e.holder } : {}), ...(e.zcu ? { zcu: e.zcu } : {}) })
  } else if (e.k === 'pass-ok') {
    const s = lastOpen(tl.waits)
    if (s && s.node === e.node) s.end = e.t
  } else if (e.phase === 'start') {
    if (!lastOpen(tl.pauses)) tl.pauses.push({ start: e.t, end: null, kind: 'pause', ...(e.reason ? { reason: e.reason } : {}) })
  } else {
    const s = lastOpen(tl.pauses)
    if (s) s.end = e.t
  }
}

/** 허가 기록이 빠져도, 차량이 기다리던 노드에 닿으면(통과 · 상태 송신 · 도착) 대기는 끝난 것으로 본다. */
function closeWaitOnArrival(tl: VehicleTimeline, a: Anchor) {
  const s = tl.waits[tl.waits.length - 1]
  if (!s || s.end !== null || s.node === undefined) return
  const atNode = 'node' in a.place ? a.place.node : undefined
  if (atNode === s.node) s.end = a.t
}

/**
 * 정렬 · 중복 제거된 이벤트(sortAndDedupe 결과)로 차량별 타임라인을 만든다.
 * 늦게 도착한 관측이 이미 지나온 자리를 가리키면(뒤로 가는 일방통행 위반) 빼고 staleDropped로 센다.
 */
export function buildTimelines(
  index: RailMapIndex,
  events: readonly PositionEvent[],
  /** 측정용: 경로 복원(routeBetween)에 쓴 시간을 더한다 */
  profile?: { routeMs: number; routeCalls: number },
): { timelines: Map<string, VehicleTimeline>; summary: TimelineSummary } {
  const builder = createTimelineBuilder(index, profile)
  for (const e of events) builder.add(e)
  return builder.finish()
}

export interface TimelineBuilder {
  /** 정렬 · 중복 제거된 순서대로 넣는다 */
  add(e: PositionEvent): void
  finish(): { timelines: Map<string, VehicleTimeline>; summary: TimelineSummary }
}

/**
 * buildTimelines를 조금씩 나눠 돌리는 형태. 화면은 묶음마다 넣고 그 사이 브라우저에 양보해(멈춤 없이) 큰 로그를 불러온다.
 * 결과는 buildTimelines와 같다(같은 순서로 넣으면).
 */
export function createTimelineBuilder(index: RailMapIndex, profile?: { routeMs: number; routeCalls: number }): TimelineBuilder {
  const timelines = new Map<string, VehicleTimeline>()
  /** 차량별 최근 로그 경로(최신 먼저, 최대 4개). 관측마다 새 배열을 만들지 않도록 유효 기간이 지난 것만 뒤에서 뺀다 */
  const recentPaths = new Map<string, { times: number[]; nodes: number[][] }>()
  const summary: TimelineSummary = { vehicles: 0, events: 0, anchors: 0, unknownRefs: 0, staleDropped: 0, start: Infinity, end: -Infinity }

  const add = (e: PositionEvent): void => {
    summary.events++
    let tl = timelines.get(e.v)
    if (!tl) {
      tl = { vehicleId: e.v, anchors: [], routes: [], lastStatus: [], heard: [], commands: [], waits: [], pauses: [] }
      timelines.set(e.v, tl)
    }
    summary.start = Math.min(summary.start, e.t)
    summary.end = Math.max(summary.end, e.t)
    const lastHeard = tl.heard[tl.heard.length - 1]
    if (lastHeard === undefined || e.t - lastHeard >= 500) tl.heard.push(e.t)

    // 명령: 정보로만 보관
    if (e.k === 'go') {
      if (index.nodeById.has(e.to)) tl.commands.push({ t: e.t, node: e.stop ?? e.to, source: 'go' })
      else summary.unknownRefs++
      return
    }
    if (e.k === 'path') {
      let rp = recentPaths.get(e.v)
      if (!rp) recentPaths.set(e.v, (rp = { times: [], nodes: [] }))
      rp.times.unshift(e.t)
      rp.nodes.unshift(e.nodes)
      if (rp.times.length > 4) {
        rp.times.length = 4
        rp.nodes.length = 4
      }
      tl.commands.push({ t: e.t, node: e.nodes[e.nodes.length - 1], source: 'path' })
      return
    }
    if (e.k === 'status' && e.dest !== null && e.dest !== e.cur) {
      const lastCmd = tl.commands[tl.commands.length - 1]
      if (!lastCmd || lastCmd.node !== e.dest) tl.commands.push({ t: e.t, node: e.dest, source: 'status-dest' })
    }

    // 상태 구간: 위치가 아니라 대기 · 일시정지 여부
    if (e.k === 'pass-wait' || e.k === 'pass-ok' || e.k === 'pause') {
      if (e.k !== 'pause' && !index.nodeById.has(e.node)) {
        summary.unknownRefs++
        return
      }
      updateSpans(tl, e)
      return
    }

    const a = toAnchor(index, e)
    if (a === null) return
    if (a === 'unknown') {
      summary.unknownRefs++
      return
    }
    const prev = tl.anchors[tl.anchors.length - 1]
    if (!prev) {
      pushAnchor(tl, a, null)
      return
    }
    const rp = recentPaths.get(e.v)
    while (rp && rp.times.length && a.t - rp.times[rp.times.length - 1] > PATH_VALID_MS) {
      rp.times.pop()
      rp.nodes.pop()
    }
    const paths = rp ? rp.nodes : NO_PATHS
    const r0 = profile ? performance.now() : 0
    const r = routeBetween(index, prev.place, a.place, paths, maxRouteLength(a.t - prev.t))
    // 지나온 자리를 늦게 알려 준 관측인지: 새 자리 → 앞 자리가 아주 가까운데, 앞으로 가는 길은 없거나 고리를 한 바퀴 도는 길이면 뺀다
    // 뺄 조건이 '뒤쪽 거리 ≤ 앞쪽 경로의 1/20'이라 그 안만 찾는다(앞쪽이 짧은 보통 관측은 탐색이 바로 끝난다)
    const backBudget = r.ok ? Math.min(BACKTRACK_TOLERANCE_MM, r.length / 20) : BACKTRACK_TOLERANCE_MM
    const back = backBudget > 0 ? routeBetween(index, a.place, prev.place, [], backBudget, false) : null
    if (profile) {
      profile.routeMs += performance.now() - r0
      profile.routeCalls += 2
    }
    if (back?.ok && back.length > 0 && (!r.ok || r.length >= 20 * back.length)) {
      summary.staleDropped++
      return
    }
    pushAnchor(tl, a, r)
    closeWaitOnArrival(tl, a)
  }

  const finish = () => {
    summary.anchors = 0
    for (const tl of timelines.values()) summary.anchors += tl.anchors.length
    summary.vehicles = timelines.size
    if (summary.start === Infinity) summary.start = summary.end = 0
    return { timelines, summary }
  }
  return { add, finish }
}

/** 관측을 넣고, 그 시점까지의 마지막 상태 송신 위치를 함께 적어 둔다(위치 계산 때 매 프레임 뒤로 찾지 않게). */
function pushAnchor(tl: VehicleTimeline, a: Anchor, r: Route | RouteFailure | null) {
  const i = tl.anchors.length
  const prevStatus = i > 0 ? tl.lastStatus[i - 1] : -1
  tl.anchors.push(a)
  tl.routes.push(r)
  tl.lastStatus.push(a.source === 'status' || a.source === 'status-remain' ? i : prevStatus)
}
