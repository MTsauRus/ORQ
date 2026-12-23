// 시각 t의 차량 위치(DSH-514). 관측 두 개 사이만 보간하고, 마지막 관측 뒤로는 움직이지 않는다(로그 없는 구간을 지어내지 않음).
// 2D 재생 · 3D · 조회 API 출처가 같은 함수를 쓴다. 런타임 import는 같은 폴더 · 상위 순수 모듈만.
import { distanceToSegment } from '../spatialIndex.ts'
import { linkKey, pointOnLink, type RailMapIndex } from '../railMapIndex.ts'
import { resolvePlace, type MapPlace, type MotionState, type RouteIssue, type VehiclePosition } from './model.ts'
import { placeAlong } from './route.ts'
import type { StateSpan, VehicleTimeline } from './timeline.ts'

/** 이 시간 넘게 이 차량 로그가 없으면 무수신(상태 송신은 0.2~0.5초 간격) */
export const OFFLINE_MS = 10_000
/** 두 관측 사이가 이보다 길면 보간하지 않고 앞 관측 자리에 둔다 */
export const MAX_INTERPOLATION_GAP_MS = 60_000

/**
 * 정렬된 배열에서 값 ≤ t인 마지막 위치(없으면 -1). hint(지난번 결과)가 그대로거나 한두 칸 뒤면 바로 돌려준다 —
 * 재생은 시각이 조금씩 앞으로만 가므로 대부분 여기서 끝나고, 탐색(타임라인 이동)일 때만 이진 탐색한다.
 */
function lastAtOrBefore<T>(arr: readonly T[], t: number, key: (x: T) => number, hint = -1): number {
  const n = arr.length
  if (hint >= -1 && hint < n) {
    for (let i = hint, k = 0; k < 3 && i < n; i++, k++) {
      if ((i < 0 || key(arr[i]) <= t) && (i + 1 >= n || key(arr[i + 1]) > t)) return i
      if (i >= 0 && key(arr[i]) > t) break
    }
  }
  let lo = 0
  let hi = arr.length - 1
  let ans = -1
  while (lo <= hi) {
    const mid = (lo + hi) >> 1
    if (key(arr[mid]) <= t) {
      ans = mid
      lo = mid + 1
    } else hi = mid - 1
  }
  return ans
}

const anchorT = (a: { t: number }) => a.t
const commandT = anchorT
const identity = (x: number) => x
const spanStart = (s: StateSpan) => s.start

/** 차량별 지난 계산 위치(배열 번호). 타임라인 객체에 붙여 두고, 타임라인이 사라지면 같이 사라진다(WeakMap). */
interface Cursor {
  a: number
  h: number
  c: number
  w: number
  p: number
}
const cursors = new WeakMap<VehicleTimeline, Cursor>()
function newCursor(tl: VehicleTimeline): Cursor {
  const c = { a: -1, h: -1, c: -1, w: -1, p: -1 }
  cursors.set(tl, c)
  return c
}

/** 노드 위면 다음 링크(하나뿐이거나 다음 노드를 알면), 링크 위면 그 링크. */
function headingFor(index: RailMapIndex, place: MapPlace, next: number | null | undefined): number | undefined {
  if ('link' in place) return place.link
  if (next) {
    const l = index.linkByEnds.get(linkKey(place.node, next))
    if (l) return l.id
  }
  const out = index.linksFrom.get(place.node)
  return out && out.length === 1 ? out[0].id : undefined
}


/** 시각 t의 위치. 첫 관측 전이면 null(위치 모름 — 그리지 않음). */
export function positionAt(index: RailMapIndex, tl: VehicleTimeline, t: number): VehiclePosition | null {
  const c = (cursors.get(tl) ?? newCursor(tl))
  const i = (c.a = lastAtOrBefore(tl.anchors, t, anchorT, c.a))
  if (i < 0) return null
  const a = tl.anchors[i]
  const b = tl.anchors[i + 1]
  const hi = (c.h = lastAtOrBefore(tl.heard, t, identity, c.h))
  const lastHeard = hi >= 0 ? tl.heard[hi] : a.t
  const si = tl.lastStatus[i]
  const st = si >= 0 ? tl.anchors[si] : undefined
  const ci = (c.c = lastAtOrBefore(tl.commands, t, commandT, c.c))
  const cmd = ci >= 0 ? tl.commands[ci] : undefined

  const span = activeSpan(tl, t, c)
  // 프레임마다 차량 수천 대를 만들므로 펼침 연산자 대신 필요한 속성만 붙인다
  const pos: VehiclePosition = { vehicleId: tl.vehicleId, kind: 'observed', place: a.place, at: t, observedAt: a.t, lastHeardAt: lastHeard, state: 'unknown' }
  if (st?.next) pos.nextNode = st.next
  if (st && st.vel !== null && st.vel !== undefined) pos.velocity = st.vel
  if (cmd) pos.commanded = { node: cmd.node, at: cmd.t, source: cmd.source }
  if (span?.kind === 'pass-wait') {
    pos.waiting = { by: span.by ?? 'unknown' }
    if (span.holder) pos.waiting.holder = span.holder
    if (span.zcu) pos.waiting.zcu = span.zcu
  }

  let moving = false
  if (b && t > a.t) {
    const r = tl.routes[i + 1]
    let issue: RouteIssue | undefined
    if (b.t - a.t > MAX_INTERPOLATION_GAP_MS) issue = 'gap'
    else if (!r) issue = 'unreachable'
    else if (!r.ok) issue = r.issue
    else if (r.length > 0) {
      const fraction = (t - a.t) / (b.t - a.t)
      const place = placeAlong(r, fraction * r.length)
      if (place) {
        pos.kind = 'estimated'
        pos.place = place
        pos.estimate = {
          fromAt: a.t,
          toAt: b.t,
          routeSource: r.source,
          routeLinks: r.segments.map((s) => s.link),
          distance: r.length,
          fraction,
        }
        moving = true
      }
    }
    if (issue && !samePlace(a.place, b.place)) pos.issue = issue
  }

  // 상태: 근거가 없으면 unknown
  let state: MotionState = 'unknown'
  if (t - lastHeard > OFFLINE_MS) state = 'offline'
  else if (span?.kind === 'pass-wait' && !(st && typeof st.vel === 'number' && st.vel > 0 && st.t > span.start)) state = 'waiting'
  else if (span?.kind === 'pause') state = 'stopped'
  else if (moving) state = 'moving'
  else if (st && typeof st.vel === 'number') state = st.vel > 0 ? 'moving' : 'stopped'
  else if (a.source === 'arrival') state = 'stopped'
  pos.state = state
  if (state !== 'waiting') delete pos.waiting

  const nextForHeading = pos.estimate ? undefined : st?.next
  pos.headingLink = headingFor(index, pos.place, nextForHeading)
  return pos
}

/** 시각 t에 열려 있는 상태 구간(통과 대기 우선). 종류별로 구간이 겹치지 않아 이진 탐색 한 번이면 된다. 닫히지 않은 구간은 이 차량 마지막 로그까지만. */
function activeSpan(tl: VehicleTimeline, t: number, c: Cursor): StateSpan | undefined {
  const lastHeard = tl.heard[tl.heard.length - 1] ?? -Infinity
  const w = (c.w = lastAtOrBefore(tl.waits, t, spanStart, c.w))
  if (w >= 0 && t <= (tl.waits[w].end ?? lastHeard)) return tl.waits[w]
  const p = (c.p = lastAtOrBefore(tl.pauses, t, spanStart, c.p))
  if (p >= 0 && t <= (tl.pauses[p].end ?? lastHeard)) return tl.pauses[p]
  return undefined
}

function samePlace(a: MapPlace, b: MapPlace): boolean {
  if ('node' in a && 'node' in b) return a.node === b.node
  if ('link' in a && 'link' in b) return a.link === b.link && Math.abs(a.offset - b.offset) < 1
  return false
}

/** 여러 차량의 시각 t 위치(위치를 모르는 차량은 빠짐). */
export function positionsAt(index: RailMapIndex, timelines: Iterable<VehicleTimeline>, t: number): VehiclePosition[] {
  const out: VehiclePosition[] = []
  for (const tl of timelines) {
    const p = positionAt(index, tl, t)
    if (p) out.push(p)
  }
  return out
}

export interface PositionStats {
  /** 표본(차량 × 시각) 수 — 첫 관측 뒤만 */
  samples: number
  observed: number
  estimated: number
  /** 경로를 못 정해 앞 관측 자리에 둔 표본 */
  held: Record<RouteIssue, number>
  states: Record<MotionState, number>
  /** 레일(링크 선분) 밖에 그려질 표본 — 0이어야 한다 */
  offRail: number
  /** 이웃 관측 쌍의 경로 출처 · 실패 */
  pairs: Record<string, number>
}

/** 재생 범위를 stepMs 간격으로 훑어 위치 등급 · 상태 · 경로 복원 결과를 센다(검증용). */
export function evaluatePositions(index: RailMapIndex, timelines: Iterable<VehicleTimeline>, start: number, end: number, stepMs: number): PositionStats {
  const stats: PositionStats = {
    samples: 0,
    observed: 0,
    estimated: 0,
    held: { ambiguous: 0, unreachable: 0, 'too-far': 0, gap: 0 },
    states: { moving: 0, stopped: 0, waiting: 0, offline: 0, unknown: 0 },
    offRail: 0,
    pairs: {},
  }
  for (const tl of timelines) {
    for (let i = 1; i < tl.routes.length; i++) {
      const r = tl.routes[i]
      const key = !r ? 'none' : r.ok ? r.source : `fail:${r.issue}`
      stats.pairs[key] = (stats.pairs[key] ?? 0) + 1
    }
    for (let t = start; t <= end; t += stepMs) {
      const p = positionAt(index, tl, t)
      if (!p) continue
      stats.samples++
      if (p.kind === 'estimated') stats.estimated++
      else stats.observed++
      if (p.issue) stats.held[p.issue]++
      stats.states[p.state]++
      if (!onRail(index, p.place)) stats.offRail++
    }
  }
  return stats
}

/** 자리의 좌표가 맵 링크 선분(또는 노드) 위인지 — 1mm 허용. */
export function onRail(index: RailMapIndex, place: MapPlace): boolean {
  const pt = resolvePlace(index, place)
  if (!pt) return false
  if ('node' in place) return true
  const l = index.linkById.get(place.link)!
  if (place.offset < -1e-6 || place.offset > l.length + 1e-6) return false
  const a = index.nodeById.get(l.from)!
  const b = index.nodeById.get(l.to)!
  const p = pointOnLink(index, l.id, place.offset)!
  return distanceToSegment(p.x, p.y, a.x, a.y, b.x, b.y) <= 1
}
