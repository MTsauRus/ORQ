// 실시간 차량 위치 계산(DSH-514). 지금까지 받은 관측만으로 현재 위치를 낸다 — 표시 지연이 꺼져 있으면 미래 관측을 쓰지 않는다(인과적).
// 재생 계산기(timeline · estimator)는 전체 타임라인으로 앞 · 뒤 관측 사이를 보간하므로 실시간에는 쓸 수 없다(result.md §11 · §12).
// 차량마다 최신 상태 하나만 들고(전체 타임라인 없음), 위치는 마지막 관측 + 속도 × 경과 시간을 레일을 따라 민다.
// 다음 링크를 모르면(분기인데 명령 · 경로가 없으면) 고르지 않고 노드에 멈춘다. 런타임 import는 순수 모듈만(Node 검사 스크립트).
// 입력은 normalize.ts의 PositionEvent — 실시간 API 계약이 정해지면 그 응답을 이 형식으로 바꿔 넣는다.
//
// 표시 지연(displayDelay.ts)이 켜져 있으면 수신 모듈이 보여 주는 시각 T 뒤의 관측을 미리 알려 준다(preview — 계산기 상태는 바꾸지 않음).
// 그러면 T 직전 관측과 T 직후 관측 사이를 레일 경로를 따라 보간한다(두 관측의 속도로 Hermite, 단조 보정) — 미는 추정이 브레이크 · 빠른 차량에서
// 앞서 갔다 뒤로 돌아오는 일이 없다. 다음 관측이 없을 때만 예전처럼 민다. 어느 쪽이든 같은 경로에서 마지막으로 낸 자리보다 뒤로 가지 않는다.
import { linkKey, type RailMapIndex } from '../railMapIndex.ts'
import type { MapPlace, MotionState, VehiclePosition } from './model.ts'
import type { PositionEvent } from './normalize.ts'

/**
 * 실시간 추정에 쓰는 보고 속도 상한(mm/s). 재생 계산기의 MAX_SPEED_MM_S(6 m/s, timeline.ts)와 따로 둔다 —
 * 시연 차량은 더 빠를 수 있어, 6 m/s로 자르면 빠른 차량이 처져 보인다
 */
export const LIVE_MAX_SPEED_MM_S = 12_000

export interface LiveConfig {
  /** 마지막 관측 뒤 이만큼만 앞으로 민다(ms). 그 뒤로는 그 자리에 둔다(예측 중단) */
  maxExtrapolationMs: number
  /** 이 시간 넘게 로그가 없으면 무수신(ms) */
  offlineMs: number
  /** 보고 속도 상한(mm/s) — 이보다 크면 이 값으로(이상값 막기용, 기본 LIVE_MAX_SPEED_MM_S) */
  maxSpeedMmS: number
  /** 마지막 관측에서 몇 개 링크까지 넘어갈 수 있는지 */
  maxLinksAhead: number
  /** 명령 · 경로를 다음 링크 근거로 쓰는 기간(ms) */
  commandValidMs: number
  /** 시각은 새로운데 이미 지나온 자리를 가리키는 관측을 버리는 기간(ms). 이보다 오래 지났으면 고리를 돌아온 것으로 보고 받는다 */
  staleWindowMs: number
}

export const DEFAULT_LIVE_CONFIG: Readonly<LiveConfig> = {
  maxExtrapolationMs: 2000,
  offlineMs: 10_000,
  maxSpeedMmS: LIVE_MAX_SPEED_MM_S,
  maxLinksAhead: 3,
  commandValidMs: 5 * 60_000,
  staleWindowMs: 2000,
}

/** 한 건을 어떻게 처리했는지 */
export type IngestResult = 'accepted' | 'duplicate' | 'late' | 'stale' | 'unknown' | 'ignored'

/** 앞으로 밀다 멈춘 이유: 허가 대기 노드 · 다음 링크를 정할 근거 없음(분기) · 막다른 노드 · 링크 수 상한 */
export type StopReason = 'wait-node' | 'ambiguous' | 'dead-end' | 'max-links'

export interface LivePosition extends VehiclePosition {
  /** 마지막 관측 뒤 앞으로 민 거리(mm). 0이면 관측 자리 그대로 */
  extrapolatedMm: number
  /** 마지막 관측이 maxExtrapolationMs보다 오래돼 더 밀지 않음 */
  predictionLimited: boolean
  /** 앞으로 밀다 멈춘 이유. 멈춰 있어도 state는 상태 송신 기준(주행이면 moving) */
  stopReason?: StopReason
}

/** 위치의 기준이 되는 마지막 관측 */
interface LiveAnchor {
  t: number
  place: MapPlace
}

/** 아직 계산기에 넣지 않은(보여 주는 시각보다 뒤) 위치 관측 — 보간의 끝점 */
interface Preview {
  e: PositionEvent
  place: MapPlace | null
  /** 그 관측의 속도(mm/s). 모르면(통과) NaN */
  vel: number
}

/** 경로 한 조각: 링크 위 o0 → o1(mm) */
interface RouteSeg {
  link: number
  o0: number
  o1: number
}

interface Route {
  dist: number
  segs: RouteSeg[]
}

/** 기준 관측 → 다음 관측 보간 준비(기준 · 다음 관측이 같으면 다시 계산하지 않는다) */
interface Segment {
  a: LiveAnchor
  p: Preview | null
  /** null이면 기준 자리에 둔다(이을 수 없는 다음 관측 — 뒤로 가거나 너무 멂) */
  route: Route | null
}

/** 보간 경로를 찾는 링크 수 상한 */
const ROUTE_MAX_LINKS = 6
/** 다음 관측을 몇 개까지 보고 이을 것을 찾는가(지난 자리로 버려질 관측을 건너뛴다) */
const LOOKAHEAD_MAX = 8
/** 차량별 미리 받은 관측 수 상한(넘으면 오래된 것부터 뺀다) */
const PREVIEW_KEEP = 512
/** 뒤로 가지 않게 잡는 거리 상한(mm) — 이보다 멀리 뒤면 다른 자리로 옮겨진 것으로 보고 따른다 */
const MONOTONIC_MAX_MM = 30_000
/** 뒤로 가지 않게 잡는 기억의 유효 시간(ms) */
const MONOTONIC_KEEP_MS = 10_000
/** 두 관측 사이에서 그럴듯한 이동 거리: 두 속도 중 큰 값 × 시간 + ½ × 이 가속도 × 시간² + 여유 */
const PLAUSIBLE_ACCEL_MM_S2 = 3000
const PLAUSIBLE_SLACK_MM = 1000
/** 감속도를 재는 두 상태 송신의 최대 간격(ms)과 감속도 상한(mm/s²) */
const DECEL_WINDOW_MS = 1500
const MAX_DECEL_MM_S2 = 10_000

const plausibleMm = (v0: number, v1: number, dtMs: number) => {
  const dt = Math.max(0, dtMs) / 1000
  const v = Math.max(Number.isFinite(v0) ? v0 : 0, Number.isFinite(v1) ? v1 : 0)
  return v * dt + 0.5 * PLAUSIBLE_ACCEL_MM_S2 * dt * dt + PLAUSIBLE_SLACK_MM
}

/** 상태 송신이 정차인가(motionFrom과 같은 규칙) */
const statusStopped = (e: PositionEvent & { k: 'status' }) => !((e.vel ?? 0) > 0) || e.next === null || e.next === e.cur

interface VehicleState {
  id: string
  anchor: LiveAnchor | null
  /** 같은 관측(중복) 판정용: 종류 · 시각 · 자리 · 속도 · 다음 노드 */
  anchorKey: string
  /** 기준 관측 시점의 속도(mm/s) — 보간 시작 기울기. 정차 0, 통과는 마지막 상태 송신 속도 */
  anchorVel: number
  /** 지난 자리 관측(stale)이 알려 준 대로, 기준 자리에 이 시각에야 닿는다 — 그 전에는 기준 자리에서 밀지 않는다 */
  holdUntil: number
  /** 마지막으로 낸 자리(뒤로 가지 않게) */
  lastOut: { place: MapPlace; at: number; headingLink: number | undefined } | null
  /** 보간 준비 캐시 */
  seg: Segment | null
  /** 마지막 상태 송신의 속도(mm/s)와 정지 여부 */
  speed: number
  stopped: boolean
  /** 직전 두 주행 상태 송신 사이 감속도(mm/s², 0이면 감속 아님) — 다음 관측을 모를 때 미는 거리를 줄인다(브레이크 중 앞서 가지 않게) */
  decel: number
  /** 마지막 상태 송신의 시각 · 속도(감속도 계산용) */
  lastStatus: { t: number; vel: number } | null
  /** 마지막 상태 송신의 다음 노드 */
  next: number | null
  lastHeard: number
  /** 열린 통과 대기(앞으로 지날 노드)와 시작 시각 */
  wait: { node: number; t: number } | null
  /** 주행 명령: 출발 노드 → 도착 노드(최근 것만, 그 노드를 지나면 지움) */
  goNext: Map<number, { to: number; t: number }>
  /** 최근 계획 경로(노드 순서) */
  path: { nodes: number[]; t: number } | null
}

export interface LiveStats {
  events: number
  accepted: number
  duplicate: number
  late: number
  stale: number
  unknown: number
  ignored: number
}

const GO_KEEP = 8

const placeKey = (p: MapPlace) => ('node' in p ? `n${p.node}` : `l${p.link}@${p.offset}`)

/**
 * 두 관측 사이 이동(Hermite 3차, 끝 기울기 = 두 관측 속도). 기울기는 Fritsch–Carlson으로 줄여 단조(뒤로 가지 않음)를 보장한다.
 * dist(mm) · 속도(mm/s) · span(ms) · f(0 ~ 1) → [지난 거리(mm), 속도(mm/s)]
 */
function hermite(dist: number, v0: number, v1: number, span: number, f: number): [number, number] {
  if (!(dist > 0) || !(span > 0)) return [0, 0]
  let m0 = (Math.max(0, v0) * span) / 1000
  let m1 = (Math.max(0, v1) * span) / 1000
  const al = m0 / dist
  const be = m1 / dist
  const r = al * al + be * be
  if (r > 9) {
    const k = 3 / Math.sqrt(r)
    m0 *= k
    m1 *= k
  }
  const f2 = f * f
  const f3 = f2 * f
  const d = (f3 - 2 * f2 + f) * m0 + (-2 * f3 + 3 * f2) * dist + (f3 - f2) * m1
  const dd = (3 * f2 - 4 * f + 1) * m0 + (-6 * f2 + 6 * f) * dist + (3 * f2 - 2 * f) * m1
  return [Math.min(dist, Math.max(0, d)), Math.max(0, (dd / span) * 1000)]
}

/** 경로를 따라 d(mm) 간 자리를 pos.place에 넣고 그 링크를 돌려준다. 끝까지 갔으면 끝 자리(관측 자리 그대로) */
function placeAlong(r: Route, d: number, end: MapPlace, pos: { place: MapPlace }): number | undefined {
  let left = d
  for (const sg of r.segs) {
    const len = sg.o1 - sg.o0
    if (left < len) {
      pos.place = { link: sg.link, offset: sg.o0 + left }
      return sg.link
    }
    left -= len
  }
  pos.place = end
  return r.segs.length ? r.segs[r.segs.length - 1].link : undefined
}

function checkConfig(c: LiveConfig): LiveConfig {
  for (const [k, v] of Object.entries(c)) if (!Number.isFinite(v) || v < 0) throw new RangeError(`LiveConfig.${k}는 0 이상의 수여야 합니다: ${v}`)
  return c
}

/**
 * 차량별 최신 상태를 들고 실시간 위치를 계산한다. 차량끼리 상태를 나누지 않는다.
 * 쓰는 법: 받은 이벤트를 ingest()로 넣고, 지금 시각으로 positionsAt(now)을 부른다.
 * 조회 시각은 넣은 이벤트 시각 이상이어야 한다 — 더 이른 시각을 물으면 그 뒤 관측 자리가 그대로 나온다(관측 시각 > 조회 시각).
 */
export class LiveTracker {
  readonly config: LiveConfig
  readonly stats: LiveStats = { events: 0, accepted: 0, duplicate: 0, late: 0, stale: 0, unknown: 0, ignored: 0 }
  private readonly vehicles = new Map<string, VehicleState>()
  /** 차량별 미리 받은 위치 관측(발생 시각순) — preview()로 넣고 ingest()로 같은 이벤트가 들어오면 뺀다 */
  private readonly ahead = new Map<string, Preview[]>()
  private readonly index: RailMapIndex

  constructor(index: RailMapIndex, config: Partial<LiveConfig> = {}) {
    this.index = index
    this.config = checkConfig({ ...DEFAULT_LIVE_CONFIG, ...config })
  }

  get size(): number {
    return this.vehicles.size
  }

  vehicleIds(): IterableIterator<string> {
    return this.vehicles.keys()
  }

  /** 차량 하나(또는 전부)의 상태를 지운다 — 재연결 · 재기동 뒤 처음부터 다시 받을 때 */
  reset(vehicleId?: string): void {
    if (vehicleId === undefined) {
      this.vehicles.clear()
      this.ahead.clear()
    } else {
      this.vehicles.delete(vehicleId)
      this.ahead.delete(vehicleId)
    }
  }

  /**
   * 아직 넣지 않은 미래 관측을 알려 준다(표시 지연 대기열). 상태는 바꾸지 않고, 보여 주는 시각 T의 위치를 T 직전 · 직후 관측 사이 보간으로 낸다.
   * 나중에 같은 이벤트 객체를 ingest()하면 목록에서 빠진다. 위치 관측(상태 송신 · 통과 · 도착)만 쓴다.
   */
  preview(e: PositionEvent): void {
    if (e.k !== 'status' && e.k !== 'through' && e.k !== 'arrival' && e.k !== 'at-node') return
    let list = this.ahead.get(e.v)
    if (!list) {
      list = []
      this.ahead.set(e.v, list)
    }
    const vel = e.k === 'status' ? (statusStopped(e) ? 0 : Math.min(e.vel ?? 0, this.config.maxSpeedMmS)) : e.k === 'through' ? Number.NaN : 0
    const p: Preview = { e, place: this.placeOf(e), vel }
    // 발생 시각순(같으면 넣은 순서). 보통 맨 뒤에 붙는다
    let i = list.length
    while (i > 0 && list[i - 1].e.t > e.t) i--
    list.splice(i, 0, p)
    if (list.length > PREVIEW_KEEP) list.shift()
  }

  /** 미리 받은 관측을 모두 버린다(대기열을 비울 때) */
  clearPreviews(): void {
    this.ahead.clear()
  }

  private unpreview(e: PositionEvent) {
    const list = this.ahead.get(e.v)
    if (!list) return
    for (let i = 0; i < list.length; i++) {
      if (list[i].e === e) {
        list.splice(i, 1)
        break
      }
    }
    if (list.length === 0) this.ahead.delete(e.v)
  }

  /**
   * 이벤트 한 건. 시각 순서가 조금 뒤섞여 와도 되지만, 기준 관측보다 앞선 위치 관측은 버린다(late).
   * 중복은 종류 · 시각 · 자리 · 속도 · 다음 노드가 모두 같을 때만 알아본다 — 원본 식별자가 없으므로 같은 밀리초의 실제로 다른 관측 둘은 구분하지 못한다.
   */
  ingest(e: PositionEvent): IngestResult {
    this.stats.events++
    const r = this.apply(e)
    this.stats[r]++
    return r
  }

  private state(id: string): VehicleState {
    let s = this.vehicles.get(id)
    if (!s) {
      s = {
        id,
        anchor: null,
        anchorKey: '',
        anchorVel: 0,
        holdUntil: -Infinity,
        lastOut: null,
        seg: null,
        speed: 0,
        stopped: true,
        decel: 0,
        lastStatus: null,
        next: null,
        lastHeard: -Infinity,
        wait: null,
        goNext: new Map(),
        path: null,
      }
      this.vehicles.set(id, s)
    }
    return s
  }

  private apply(e: PositionEvent): IngestResult {
    const index = this.index
    if (this.ahead.size) this.unpreview(e)
    const s = this.state(e.v)
    if (e.t > s.lastHeard) s.lastHeard = e.t
    switch (e.k) {
      case 'heard':
        return 'accepted'
      case 'go': {
        if (!index.nodeById.has(e.from) || !index.nodeById.has(e.to)) return 'unknown'
        const prev = s.goNext.get(e.from)
        if (prev && prev.t > e.t) return 'late'
        // 꽉 차면 가장 오래 전에 넣은 출발 노드부터 뺀다(늦게 온 옛 명령이 새 명령을 밀어낼 수 있음 — 상한 8개라 드묾)
        s.goNext.delete(e.from)
        s.goNext.set(e.from, { to: e.to, t: e.t })
        if (s.goNext.size > GO_KEEP) s.goNext.delete(s.goNext.keys().next().value as number)
        return 'accepted'
      }
      case 'path':
        if (s.path && s.path.t > e.t) return 'late'
        s.path = { nodes: e.nodes, t: e.t }
        return 'accepted'
      case 'pass-wait':
        if (!index.nodeById.has(e.node)) return 'unknown'
        if (s.anchor && e.t < s.anchor.t && this.reached(s, e.node)) return 'late'
        s.wait = { node: e.node, t: e.t }
        return 'accepted'
      case 'pass-ok':
        if (!s.wait || s.wait.node !== e.node) return 'ignored'
        if (e.t < s.wait.t) return 'late'
        s.wait = null
        return 'accepted'
      case 'pause':
        // 일시정지 기록은 차량이 움직이는 중에도 올 수 있다.
        // 멈춤 · 주행은 상태 송신 속도로만 정한다
        return 'ignored'
      case 'status':
      case 'through':
      case 'arrival':
      case 'at-node':
        return this.observe(s, e)
      default:
        return 'ignored'
    }
  }

  /** 위치 관측: 최신이면 기준 자리를 바꾸고, 이미 지난 자리면 자리는 두고 버린다 */
  private observe(s: VehicleState, e: PositionEvent & { k: 'status' | 'through' | 'arrival' | 'at-node' }): IngestResult {
    const place = this.placeOf(e)
    if (!place) return 'unknown'
    const key = e.k === 'status' ? `${e.k}|${e.t}|${placeKey(place)}|${e.vel}|${e.next}` : `${e.k}|${e.t}|${placeKey(place)}`
    let logicalStop = false
    if (s.anchor) {
      const a = s.anchor
      if (key === s.anchorKey) return 'duplicate'
      if (e.t < a.t) return 'late'
      if (this.relocates(s, a, e, place)) {
        // 정거장 출발: 노드에 '도착'으로 서 있던 차가 실제 선 자리(그 노드로 들어오는 링크 중간)에서 출발한다. 그 자리로 옮기고,
        // 노드 기준으로 '뒤로 가지 않게' 잡던 기억은 버린다(3D 견학은 정거장 노드에 선 차를 포트 자리에 그린다 — 같은 자리에서 이어진다)
        s.lastOut = null
      } else if (e.t - a.t <= this.config.staleWindowMs && this.behind(a.place, place)) {
        // 자리는 늦게 알려진 것이지만 속도 · 정지 여부는 이 시각의 값이다
        if (e.k === 'status') {
          this.motionFrom(s, e)
          // 기준 자리는 이 관측보다 앞이다 — 이 속도로 기준 자리에 닿는 시각까지는 기준 자리에서 밀지 않는다(앞서 가지 않게)
          const back = s.speed > 0 ? this.route(place, a.place, 2, MONOTONIC_MAX_MM) : null
          s.holdUntil = back ? Math.max(s.holdUntil, e.t + (back.dist / s.speed) * 1000) : s.holdUntil
        }
        return 'stale'
      } else if ('node' in place && 'link' in a.place && this.index.linkById.get(a.place.link)!.to === place.node) {
        // 링크 위 차가 링크 끝 노드를 지남 · 도착했다는데, 마지막 속도로는 그 시간 안에 닿을 수 없는 거리 — 차량이 정거장(포트 자리,
        // 링크 중간)에 서면서 통과 · 도착을 알릴 수 있다. 자리는 노드로 받되(정거장 도착) 정차로 본다(그 노드에서 계속 밀지 않게)
        const l = this.index.linkById.get(a.place.link)!
        logicalStop = l.length - a.place.offset > plausibleMm(s.anchorVel, 0, e.t - a.t)
      }
    }
    s.anchor = { t: e.t, place }
    s.anchorKey = key
    s.holdUntil = -Infinity
    if (e.k === 'status') this.motionFrom(s, e)
    else if (e.k === 'arrival' || e.k === 'at-node') {
      s.speed = 0
      s.stopped = true
    }
    // 통과: 속도 · 정지 여부는 마지막 상태 송신 그대로(닿을 수 없는 거리의 통과는 정차)
    if (logicalStop) {
      s.speed = 0
      s.stopped = true
    }
    s.anchorVel = s.stopped ? 0 : s.speed

    // 지난 노드: 대기를 닫고, 그 노드에서 출발하는 이미 쓴 주행 명령을 지운다(고리를 다시 돌 때 옛 갈래를 고르지 않게)
    const passed = 'link' in place ? this.index.linkById.get(place.link)!.from : e.k === 'through' ? e.from : null
    if (passed !== null) s.goNext.delete(passed)
    if (s.wait && (this.reached(s, s.wait.node) || passed === s.wait.node)) s.wait = null
    return 'accepted'
  }

  private motionFrom(s: VehicleState, e: PositionEvent & { k: 'status' }) {
    const vel = e.vel ?? 0
    s.speed = Math.min(Math.max(vel, 0), this.config.maxSpeedMmS)
    const prev = s.lastStatus
    s.decel = prev && e.t > prev.t && e.t - prev.t <= DECEL_WINDOW_MS && s.speed > 0 && prev.vel > s.speed ? Math.min(MAX_DECEL_MM_S2, ((prev.vel - s.speed) * 1000) / (e.t - prev.t)) : 0
    if (!prev || e.t >= prev.t) s.lastStatus = { t: e.t, vel: s.speed }
    s.next = e.next
    // 정차 판정: 속도 > 0이어도 다음 노드 = 현재 노드면 노드에 서 있는 것(정차 중에도 속도 값이 0이 아닐 수 있다)
    s.stopped = !(vel > 0) || e.next === null || e.next === e.cur
  }

  /** 관측 → 맵 자리. 상태 송신 해석은 timeline.ts의 statusPlace와 같은 규칙(재생 계산기를 고치지 않으려고 다시 적음) */
  private placeOf(e: PositionEvent & { k: 'status' | 'through' | 'arrival' | 'at-node' }): MapPlace | null {
    const index = this.index
    switch (e.k) {
      case 'status': {
        if (!index.nodeById.has(e.cur)) return null
        if (e.next !== null && e.next !== e.cur && e.remain !== null) {
          const l = index.linkByEnds.get(linkKey(e.cur, e.next))
          if (l && e.remain >= 0 && e.remain <= l.length) return { link: l.id, offset: l.length - e.remain }
        }
        return { node: e.cur }
      }
      case 'through': {
        const l = index.linkById.get(e.link)
        return l && l.from === e.from && l.to === e.to ? { node: e.to } : null
      }
      default:
        return index.nodeById.has(e.node) ? { node: e.node } : null
    }
  }

  /** 새 자리가 지금 기준 자리보다 뒤(이미 지나온 곳)인가 — 일방통행 레일에서 한 걸음 안만 본다 */
  private behind(cur: MapPlace, nu: MapPlace): boolean {
    const index = this.index
    if ('link' in cur) {
      const l = index.linkById.get(cur.link)!
      if ('link' in nu) return nu.link === cur.link ? nu.offset < cur.offset : index.linkById.get(nu.link)?.to === l.from
      return nu.node === l.from
    }
    if ('link' in nu) return index.linkById.get(nu.link)?.to === cur.node
    return nu.node !== cur.node && index.linkByEnds.has(linkKey(nu.node, cur.node)) && !index.linkByEnds.has(linkKey(cur.node, nu.node))
  }

  /** 노드에 정차해 있던 차가 그 노드로 들어오는 링크 위 주행 상태 송신을 보냄 — 실제로는 링크 중간(정거장 포트 자리)에 서 있었다 */
  private relocates(s: VehicleState, a: LiveAnchor, e: PositionEvent, place: MapPlace): boolean {
    return e.k === 'status' && !statusStopped(e) && s.stopped && 'node' in a.place && 'link' in place && this.index.linkById.get(place.link)?.to === a.place.node
  }

  /**
   * from → to 레일 경로(앞으로만, 링크 maxLinks개 · 거리 maxDist 안에서 가장 짧은 것). 없으면 null.
   * 분기는 모두 본다 — 끝 자리를 알고 있으므로 명령 · 경로 없이도 갈래가 정해진다
   */
  private route(from: MapPlace, to: MapPlace, maxLinks: number, maxDist: number): Route | null {
    const index = this.index
    const head: RouteSeg[] = []
    let base = 0
    let start: number
    if ('link' in from) {
      const l = index.linkById.get(from.link)
      if (!l) return null
      if ('link' in to && to.link === from.link && to.offset >= from.offset) {
        const d = to.offset - from.offset
        return d <= maxDist ? { dist: d, segs: [{ link: l.id, o0: from.offset, o1: to.offset }] } : null
      }
      head.push({ link: l.id, o0: from.offset, o1: l.length })
      base = l.length - from.offset
      start = l.to
    } else start = from.node
    if (base > maxDist) return null
    if ('node' in to && to.node === start) return { dist: base, segs: head }
    const out: { best: Route | null } = { best: null }
    const stack: RouteSeg[] = []
    const visit = (node: number, d: number, depth: number) => {
      if (depth >= maxLinks) return
      for (const l of index.linksFrom.get(node) ?? []) {
        if ('link' in to && to.link === l.id) {
          const dd = d + to.offset
          if (dd <= maxDist && (!out.best || dd < out.best.dist)) out.best = { dist: dd, segs: [...head, ...stack, { link: l.id, o0: 0, o1: to.offset }] }
          continue
        }
        const nd = d + l.length
        if (nd > maxDist || (out.best && nd >= out.best.dist)) continue
        stack.push({ link: l.id, o0: 0, o1: l.length })
        if ('node' in to && l.to === to.node) out.best = { dist: nd, segs: [...head, ...stack] }
        else visit(l.to, nd, depth + 1)
        stack.pop()
      }
    }
    visit(start, base, 0)
    return out.best
  }

  /** 이 차량이 노드 n에 이미 닿았는가(기준 자리가 n이거나 n에서 나가는 링크 위) */
  private reached(s: VehicleState, n: number): boolean {
    const p = s.anchor?.place
    if (!p) return false
    if ('node' in p) return p.node === n
    return this.index.linkById.get(p.link)?.from === n
  }

  /** 노드에서 나갈 링크: 한 갈래면 그것, 분기면 주행 명령 → 계획 경로 순. 근거가 없으면 null(고르지 않음) */
  private nextLinkFrom(s: VehicleState, node: number, t: number): number | null | 'dead-end' {
    const out = this.index.linksFrom.get(node)
    if (!out || out.length === 0) return 'dead-end'
    if (out.length === 1) return out[0].id
    const valid = this.config.commandValidMs
    const go = s.goNext.get(node)
    if (go && t - go.t <= valid) {
      const l = this.index.linkByEnds.get(linkKey(node, go.to))
      if (l) return l.id
    }
    if (s.path && t - s.path.t <= valid) {
      const nodes = s.path.nodes
      const i = nodes.indexOf(node)
      // 경로에 같은 노드가 두 번 나오면(고리) 어느 쪽인지 모르므로 쓰지 않는다
      if (i >= 0 && i === nodes.lastIndexOf(node) && i + 1 < nodes.length) {
        const l = this.index.linkByEnds.get(linkKey(node, nodes[i + 1]))
        if (l) return l.id
      }
    }
    return null
  }

  /** 차량 하나의 시각 t 위치. 관측 전이면 null */
  /** 계산기에 이미 넣은(= 화면에 반영된) 이 차량의 마지막 발생 시각. 아직 없으면 undefined — 무수신 판정(offlineMs)이 쓰는 값 */
  lastHeardOf(vehicleId: string): number | undefined {
    const t = this.vehicles.get(vehicleId)?.lastHeard
    return t !== undefined && Number.isFinite(t) ? t : undefined
  }

  positionOf(vehicleId: string, t: number): LivePosition | null {
    const s = this.vehicles.get(vehicleId)
    return s ? this.compute(s, t) : null
  }

  /** 모든 차량의 시각 t 위치(관측 전인 차량은 빠짐) */
  positionsAt(t: number): LivePosition[] {
    const out: LivePosition[] = []
    for (const s of this.vehicles.values()) {
      const p = this.compute(s, t)
      if (p) out.push(p)
    }
    return out
  }

  /**
   * 보여 주는 시각 t 뒤의 첫 '이을 수 있는' 미리 받은 관측과 그 경로. 미리 받은 관측이 없으면 undefined(밀어서 추정),
   * 있는데 이을 수 없으면(뒤 · 너무 멂 · 정거장 출발처럼 자리를 옮김) route null(기준 자리에 둔다).
   */
  private segmentAt(s: VehicleState, a: LiveAnchor, t: number): Segment | undefined {
    const list = this.ahead.get(s.id)
    if (!list) return undefined
    let first: Preview | null = null
    let seen = 0
    for (const p of list) {
      if (p.e.t <= t || p.e.t <= a.t || !p.place) continue
      if (seen++ >= LOOKAHEAD_MAX) break
      first ??= p
      const cached = s.seg
      if (cached && cached.a === a && cached.p === p) return cached
      const reach = this.route(a.place, p.place, ROUTE_MAX_LINKS, plausibleMm(s.anchorVel, p.vel, p.e.t - a.t))
      if (reach) return (s.seg = { a, p, route: reach })
      // 계산기가 지난 자리로 버릴 관측이면 건너뛰고 그다음을 본다. 아니면(받아들여 자리를 옮길 관측) 거기까지 기준 자리에 둔다
      if (!this.relocates(s, a, p.e, p.place) && p.e.t - a.t <= this.config.staleWindowMs && this.behind(a.place, p.place)) continue
      return (s.seg = { a, p, route: null })
    }
    return first ? { a, p: first, route: null } : undefined
  }

  private compute(s: VehicleState, t: number): LivePosition | null {
    const a = s.anchor
    if (!a) return null
    const cfg = this.config
    const pos: LivePosition = {
      vehicleId: s.id,
      kind: 'observed',
      place: a.place,
      at: t,
      observedAt: a.t,
      lastHeardAt: s.lastHeard,
      state: 'unknown',
      extrapolatedMm: 0,
      predictionLimited: false,
    }
    if (s.next !== null) pos.nextNode = s.next
    pos.velocity = s.speed

    let moving = !s.stopped && s.speed > 0
    let lastLink: number | undefined
    const seg = this.ahead.size ? this.segmentAt(s, a, t) : undefined
    if (seg && seg.p && seg.route) {
      // 다음 관측까지 보간
      const r = seg.route
      const p = seg.p
      const span = p.e.t - a.t
      const f = Math.min(1, Math.max(0, (t - a.t) / span))
      const [d, v] = hermite(r.dist, s.anchorVel, Number.isFinite(p.vel) ? p.vel : (r.dist / span) * 1000, span, f)
      pos.velocity = v
      if (r.dist > 0) moving = true
      if (d > 0) {
        lastLink = placeAlong(r, d, p.place!, pos)
        pos.kind = 'estimated'
        pos.extrapolatedMm = d
      }
    } else if (!seg) {
      // 다음 관측을 모른다: 마지막 관측에서 속도대로 민다(최대 maxExtrapolationMs)
      const dt = Math.max(0, t - Math.max(a.t, s.holdUntil))
      if (moving && dt > 0) {
        const use = Math.min(dt, cfg.maxExtrapolationMs) / 1000
        pos.predictionLimited = dt > cfg.maxExtrapolationMs
        // 감속 중이면(직전 두 상태 송신) 그 감속도로 — 멈출 거리까지만
        const a = s.decel
        const dist = a > 0 ? (use < s.speed / a ? s.speed * use - 0.5 * a * use * use : (s.speed * s.speed) / (2 * a)) : s.speed * use
        if (a > 0) pos.velocity = Math.max(0, s.speed - a * use)
        lastLink = this.advance(s, pos, dist, t)
      }
    }
    // (seg는 있는데 경로가 없으면 기준 자리에 둔다)

    let state: MotionState
    if (t - s.lastHeard > cfg.offlineMs) state = 'offline'
    else if (s.wait !== null && (!moving || pos.stopReason === 'wait-node')) state = 'waiting'
    else state = moving ? 'moving' : 'stopped'
    pos.state = state
    if (state === 'waiting') pos.waiting = { by: 'pass-wait' }
    // 진행 방향: 링크 위면 그 링크, 밀어서 노드에 닿았으면 마지막으로 지난 링크, 관측 자리 노드면 상태 송신의 다음 노드
    if ('link' in pos.place) pos.headingLink = pos.place.link
    else if (lastLink !== undefined) pos.headingLink = lastLink
    else if (s.next !== null) pos.headingLink = this.index.linkByEnds.get(linkKey(pos.place.node, s.next))?.id
    this.keepForward(s, pos, t)
    return pos
  }

  /**
   * 같은 경로에서 마지막으로 낸 자리보다 뒤로 가지 않게 한다(밀어서 앞서 간 뒤 실제 관측이 뒤에 온 경우 — 따라잡을 때까지 그 자리에 둔다).
   * 더 이른 시각을 물으면 잡지도 기억하지도 않는다. 기억은 MONOTONIC_KEEP_MS 동안, 뒤 거리는 MONOTONIC_MAX_MM까지만(그보다 멀면 옮겨진 것)
   */
  private keepForward(s: VehicleState, pos: LivePosition, t: number) {
    const last = s.lastOut
    if (last && t < last.at) return
    if (last && t - last.at <= MONOTONIC_KEEP_MS && placeKey(last.place) !== placeKey(pos.place)) {
      // 앞으로 간 거리보다 뒤로 간 거리가 짧을 때만 뒤로 간 것(작은 고리에서는 앞으로 간 것도 고리를 돌면 '뒤'로 이어진다)
      const fwd = this.route(last.place, pos.place, 3, MONOTONIC_MAX_MM)
      const back = this.route(pos.place, last.place, 3, fwd ? fwd.dist : MONOTONIC_MAX_MM)
      if (back && back.dist > 0 && (!fwd || back.dist < fwd.dist)) {
        pos.place = last.place
        pos.kind = 'estimated'
        pos.extrapolatedMm += back.dist
        if (last.headingLink !== undefined) pos.headingLink = last.headingLink
      }
    }
    s.lastOut = { place: pos.place, at: t, headingLink: pos.headingLink }
  }

  /**
   * 기준 자리에서 레일을 따라 dist(mm)만큼 민다. 근거 없는 분기 · 허가 대기 노드 · 막다른 곳 · 링크 수 상한에서는 그 노드에 멈춘다.
   * 마지막으로 지난(또는 올라선) 링크를 돌려준다.
   */
  private advance(s: VehicleState, pos: LivePosition, dist: number, t: number): number | undefined {
    const index = this.index
    let place = pos.place
    let left = dist
    let links = 0
    let moved = 0
    let lastLink: number | undefined
    while (left > 0) {
      let linkId: number
      let offset: number
      if ('node' in place) {
        if (s.wait?.node === place.node) {
          pos.stopReason = 'wait-node'
          break
        }
        const nl = this.nextLinkFrom(s, place.node, t)
        if (nl === 'dead-end' || nl === null) {
          pos.stopReason = nl === null ? 'ambiguous' : 'dead-end'
          break
        }
        if (links >= this.config.maxLinksAhead) {
          pos.stopReason = 'max-links'
          break
        }
        links++
        linkId = nl
        offset = 0
      } else {
        linkId = place.link
        offset = place.offset
      }
      const l = index.linkById.get(linkId)!
      lastLink = linkId
      const room = l.length - offset
      if (left < room) {
        place = { link: linkId, offset: offset + left }
        moved += left
        left = 0
      } else {
        place = { node: l.to }
        moved += room
        left -= room
      }
    }
    if (moved > 0) {
      pos.place = place
      pos.kind = 'estimated'
      pos.extrapolatedMm = moved
      return lastLink
    }
    return undefined
  }
}
