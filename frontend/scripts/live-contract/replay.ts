// DSH-514 실시간 위치 — 서버 흉내 재생기(시험 전용 · 운영 코드에서 쓰지 않음). F4 실험용.
// 차량별 '변환된 계약 이벤트'(toWireEvents(d3: false))를 받아
//   지연 모델(수집 구간, 서버 도착 시각 r) → 서버 도착 순서 → VehicleReducer(D3 · 축소 · seq)
//   → 서버 시계 tickMs마다 Delta(빈 틱은 안 보냄) · heartbeatMs마다 하트비트 · 요청 때 Snapshot(축소 전 서버 상태)
// 을 만들고, 메모리 전송(LiveTransport)으로 LiveFeed에 넣는다. 시계는 가짜(FakeClock) — 시뮬레이션 시각 위에서 결정적으로 돈다.
import type { LiveClock, LiveFeed, LiveTransport } from '../../src/map/position/liveFeed.ts'
import type { LiveDelta, LiveHeartbeat, LiveSnapshot, LiveStreamMessage, LiveWireEvent, LiveWireVehicle } from '../../src/map/position/liveContract.ts'
import { rng } from '../../src/map/position/liveMock.ts'
import { FakeClock, flush } from '../live-mock.ts'
import { VehicleReducer, type LinkLength, type ReducerStats, type ReductionPolicy } from './reduce.ts'
import { snapshotEventsOf } from './toWire.ts'

/**
 * 수집 구간 지연(서버 도착 시각 r = 발생 시각 t + 지연). 순서는 r → (파일 묶음 모델만) 파일 · 줄 → 원래 순서.
 * - none: r = t
 * - fixed: 모든 줄 r = t + ms(순서 그대로)
 * - per-event: 줄마다 r = t + 2·meanMs·U(0,1)(평균 meanMs, 최대 2배) — 같은 차량 안 순서가 자주 바뀌는 스트레스 조건
 * - flush: 차량마다 위상 φ ~ U(0, periodMs)로 periodMs마다 묶어 보냄. 묶음 안은 파일별로 이어 붙임(파일 안 순서 유지) — 수집 에이전트 방식
 */
export type DelayModel =
  | { kind: 'none' }
  | { kind: 'fixed'; ms: number }
  | { kind: 'per-event'; meanMs: number; seed: number }
  | { kind: 'flush'; periodMs: number; seed: number }
  /** 시험용: 도착 시각을 직접 정한다(재전송 · 지연 급등처럼 위 모델로 만들 수 없는 경우). i = 원래 순서, vehicleIndex = 차량 순번 */
  | { kind: 'custom'; label: string; arrival(e: LiveWireEvent, i: number, vehicleIndex: number): number }

export function describeDelay(d: DelayModel): string {
  switch (d.kind) {
    case 'none':
      return 'D0'
    case 'fixed':
      return `DF(${d.ms})`
    case 'per-event':
      return `DV1(${d.meanMs})#${d.seed}`
    case 'flush':
      return `DV2(${d.periodMs})#${d.seed}`
    case 'custom':
      return `custom(${d.label})`
  }
}

/** 차량 하나의 입력: 변환된 계약 이벤트(원래 줄 순서)와 각 줄의 원본 파일 번호 · 줄 번호 */
export interface VehicleInput {
  deviceId: string
  events: LiveWireEvent[]
  file: Int32Array
  line: Int32Array
}

/** 서버 도착 순서와 도착 시각 */
export function arrivalOrder(v: VehicleInput, delay: DelayModel, vehicleIndex: number): { order: Int32Array; r: Float64Array } {
  const n = v.events.length
  const r = new Float64Array(n)
  switch (delay.kind) {
    case 'none':
      for (let i = 0; i < n; i++) r[i] = v.events[i].eventTime
      break
    case 'fixed':
      for (let i = 0; i < n; i++) r[i] = v.events[i].eventTime + delay.ms
      break
    case 'per-event': {
      const u = rng(delay.seed * 1_000_003 + vehicleIndex)
      for (let i = 0; i < n; i++) r[i] = v.events[i].eventTime + 2 * delay.meanMs * u()
      break
    }
    case 'custom':
      for (let i = 0; i < n; i++) r[i] = delay.arrival(v.events[i], i, vehicleIndex)
      break
    case 'flush': {
      const P = delay.periodMs
      const phase = rng(delay.seed * 1_000_003 + vehicleIndex)() * P
      for (let i = 0; i < n; i++) r[i] = phase + Math.ceil((v.events[i].eventTime - phase) / P) * P
      break
    }
  }
  const order = Int32Array.from({ length: n }, (_, i) => i)
  const byFile = delay.kind === 'flush'
  order.sort((a, b) => r[a] - r[b] || (byFile ? v.file[a] - v.file[b] || v.line[a] - v.line[b] : 0) || a - b)
  return { order, r }
}

interface VehicleServerState {
  deviceId: string
  /** D3를 지난(축소 전) 이벤트 — 도착 순서 · 도착 시각. Snapshot 상태용 */
  passed: LiveWireEvent[]
  passedR: Float64Array
  /** 보낸 이벤트의 도착 시각 · seq(도착 순서 = seq 순서) */
  sentR: Float64Array
  sentSeq: Int32Array
  /** 도착 순서의 도착 시각과 그때까지 받은 발생 시각 최댓값(lastEventTime) */
  allR: Float64Array
  allMaxT: Float64Array
  stats: ReducerStats
}

export interface ServerStats {
  offered: number
  sentEvents: number
  sentByKind: Record<string, number>
  suppressedByKind: Record<string, number>
  livenessHeard: number
  d3Dropped: number
  /** 같은 차량 안에서 도착 순서가 발생 시각 순서와 다른(앞 이벤트보다 이른 시각) 이벤트 수 */
  arrivalInversions: number
}

/** 발생 시각순(같으면 원래 순서) — 안정 정렬 */
const byTime = (es: LiveWireEvent[]) => es.map((e, i) => [e, i] as const).sort((a, b) => a[0].eventTime - b[0].eventTime || a[1] - b[1]).map(([e]) => e)

const upperBound = (a: Float64Array, x: number) => {
  let lo = 0
  let hi = a.length
  while (lo < hi) {
    const m = (lo + hi) >> 1
    if (a[m] <= x) lo = m + 1
    else hi = m
  }
  return lo
}

export interface ReplayServerOptions {
  policy: ReductionPolicy
  delay: DelayModel
  linkLength: LinkLength
  tickMs?: number
  heartbeatMs?: number
  streamId?: string
  /** 이 서버 시각까지 보낸 Delta · 하트비트만 따로 센다(초당 값 계산용 — 실행 끝 꼬리 구간 제외) */
  countUntil?: number
}

/**
 * 서버 흉내. 생성할 때 차량별 도착 순서 · 축소 · seq를 모두 계산해 두고(입력은 결정적),
 * 재생 중에는 tick(T)로 (T − tickMs, T]에 도착한 보낼 이벤트를 Delta 하나로, snapshotAt(T)로 그 시각의 Snapshot을 만든다.
 */
export class ReplayServer {
  readonly tickMs: number
  readonly heartbeatMs: number
  readonly streamId: string
  readonly stats: ServerStats
  /** 틱 번호(ceil(r / tickMs)) → 보낼 이벤트(차량 순 · seq 순) */
  private readonly buckets = new Map<number, LiveWireEvent[]>()
  private readonly vehicles: VehicleServerState[] = []
  private readonly linkLength: LinkLength
  private streamSeq = 0
  /** 마지막으로 보낸 Delta의 크기(바이트, SSE 프레임) 누계 */
  bytes = { deltaFrames: 0, heartbeatFrames: 0, eventJson: 0, deltas: 0, heartbeats: 0 }
  /** countUntil까지(위치 구간)의 보낸 이벤트 수 · 프레임 바이트 */
  windowed = { events: 0, frameBytes: 0, byKind: {} as Record<string, number> }
  private readonly countUntil: number

  constructor(inputs: VehicleInput[], o: ReplayServerOptions) {
    this.tickMs = o.tickMs ?? 200
    this.heartbeatMs = o.heartbeatMs ?? 2000
    this.streamId = o.streamId ?? 'f4-replay'
    this.linkLength = o.linkLength
    this.countUntil = o.countUntil ?? Infinity
    const stats: ServerStats = { offered: 0, sentEvents: 0, sentByKind: {}, suppressedByKind: {}, livenessHeard: 0, d3Dropped: 0, arrivalInversions: 0 }
    inputs.forEach((v, vi) => {
      const { order, r } = arrivalOrder(v, o.delay, vi)
      const red = new VehicleReducer(o.policy, o.linkLength)
      const passed: LiveWireEvent[] = []
      const passedR: number[] = []
      const sentR: number[] = []
      const sentSeq: number[] = []
      const allR = new Float64Array(order.length)
      const allMaxT = new Float64Array(order.length)
      let maxT = -Infinity
      for (let k = 0; k < order.length; k++) {
        const i = order[k]
        const e = v.events[i]
        if (e.eventTime < maxT) stats.arrivalInversions++
        if (e.eventTime > maxT) maxT = e.eventTime
        allR[k] = r[i]
        allMaxT[k] = maxT
        const res = red.offer(e)
        if (res.action === 'drop' && res.reason === 'd3') continue
        passed.push(e)
        passedR.push(r[i])
        if (res.action === 'send') {
          sentR.push(r[i])
          sentSeq.push(res.event.seq)
          const tick = Math.ceil(r[i] / this.tickMs)
          let b = this.buckets.get(tick)
          if (!b) this.buckets.set(tick, (b = []))
          b.push(res.event)
        }
      }
      stats.offered += order.length
      stats.livenessHeard += red.stats.livenessHeard
      stats.d3Dropped += red.stats.d3Dropped
      for (const [k, n] of Object.entries(red.stats.sent)) {
        stats.sentByKind[k] = (stats.sentByKind[k] ?? 0) + n
        stats.sentEvents += n
      }
      for (const [k, n] of Object.entries(red.stats.suppressed)) stats.suppressedByKind[k] = (stats.suppressedByKind[k] ?? 0) + n
      this.vehicles.push({ deviceId: v.deviceId, passed, passedR: Float64Array.from(passedR), sentR: Float64Array.from(sentR), sentSeq: Int32Array.from(sentSeq), allR, allMaxT, stats: red.stats })
    })
    this.stats = stats
  }

  get lastStreamSeq(): number {
    return this.streamSeq
  }

  /** 서버 시각 T의 Delta((T − tickMs, T]에 도착한 것). 없으면 null(번호를 쓰지 않음) */
  tick(T: number): LiveDelta | null {
    const k = T / this.tickMs
    const events = this.buckets.get(k)
    if (!events) return null
    this.buckets.delete(k)
    const d: LiveDelta = { type: 'delta', streamId: this.streamId, streamSeq: ++this.streamSeq, serverTime: T, events }
    // 크기: SSE 프레임 그대로(event: delta\ndata: <JSON>\n\n)
    let ev = 0
    for (const e of events) ev += JSON.stringify(e).length
    this.bytes.eventJson += ev
    const envelope = JSON.stringify({ ...d, events: [] }).length + Math.max(0, events.length - 1)
    const frame = 'event: delta\ndata: '.length + envelope + ev + 2
    this.bytes.deltaFrames += frame
    this.bytes.deltas++
    if (T <= this.countUntil) {
      this.windowed.events += events.length
      this.windowed.frameBytes += frame
      for (const e of events) this.windowed.byKind[e.kind] = (this.windowed.byKind[e.kind] ?? 0) + 1
    }
    return d
  }

  heartbeat(T: number): LiveHeartbeat {
    const h: LiveHeartbeat = { type: 'heartbeat', streamId: this.streamId, streamSeq: this.streamSeq, serverTime: T }
    const frame = 'event: heartbeat\ndata: '.length + JSON.stringify(h).length + 2
    this.bytes.heartbeatFrames += frame
    this.bytes.heartbeats++
    if (T <= this.countUntil) this.windowed.frameBytes += frame
    return h
  }

  /** 서버 시각 T의 Snapshot — 축소 전 서버 상태(D3를 지난 이벤트 전부)로 만든다. 차량 seq는 그 정책이 T까지 보낸 마지막 seq */
  snapshotAt(T: number): LiveSnapshot {
    const vehicles: LiveWireVehicle[] = []
    for (const v of this.vehicles) {
      const nAll = upperBound(v.allR, T)
      if (nAll === 0) continue
      const nPassed = upperBound(v.passedR, T)
      const nSent = upperBound(v.sentR, T)
      vehicles.push({
        deviceId: v.deviceId,
        seq: nSent ? v.sentSeq[nSent - 1] : 0,
        lastEventTime: v.allMaxT[nAll - 1],
        // 이벤트 안 seq는 축소 전 원래 번호다(정렬 동점용) — 수신 모듈은 차량 seq(아래 seq)만 본다.
        // snapshotEventsOf는 시각순 입력을 가정한다 — 도착 순서가 바뀌었으면(지연 모델) 발생 시각 → 도착 순으로 다시 세운다(늦게 온 옛 관측이 최신을 덮지 않게)
        events: snapshotEventsOf(byTime(v.passed.slice(0, nPassed)), this.linkLength),
      })
    }
    return { type: 'snapshot', streamId: this.streamId, streamSeq: this.streamSeq, serverTime: T, vehicles }
  }

  /** 보낼 Delta가 있는 가장 이른 틱 번호(재생 시작점) */
  *firstTicks(): Iterable<number> {
    let min = Infinity
    for (const k of this.buckets.keys()) if (k < min) min = k
    if (min !== Infinity) yield min
  }

  /** 아직 보내지 않은 Delta가 남았는가 */
  get pending(): number {
    return this.buckets.size
  }
}

/** 메모리 전송: 여러 연결(본 수신 + 중간 합류)에 같은 메시지를 순서대로 보낸다. Snapshot은 지금 시계 시각으로 만든다 */
export class ReplayTransport implements LiveTransport {
  private readonly server: ReplayServer
  private readonly clock: LiveClock
  private readonly conns = new Set<{ message(m: LiveStreamMessage): void; closed(reason: string): void }>()
  snapshots = 0

  constructor(server: ReplayServer, clock: LiveClock) {
    this.server = server
    this.clock = clock
  }

  open(handlers: { message(m: LiveStreamMessage): void; closed(reason: string): void }): { close(): void } {
    this.conns.add(handlers)
    return { close: () => this.conns.delete(handlers) }
  }

  snapshot(signal: AbortSignal): Promise<LiveSnapshot> {
    this.snapshots++
    if (signal.aborted) return Promise.reject(new Error('aborted'))
    return Promise.resolve(this.server.snapshotAt(this.clock.now()))
  }

  broadcast(m: LiveStreamMessage): void {
    for (const c of [...this.conns]) c.message(m)
  }

  get connections(): number {
    return this.conns.size
  }
}

export interface DriveOptions {
  server: ReplayServer
  /** 본 수신 모듈 · 중간 합류 수신 모듈을 만든다(같은 전송 · 같은 시계) */
  makeFeed(transport: ReplayTransport, clock: FakeClock): LiveFeed
  /** 본 수신 시작(Snapshot) 시각 — tickMs의 배수 */
  start: number
  /** 마지막 표본 시각 */
  end: number
  /** 표본 간격 — tickMs의 약수 */
  stepMs: number
  /** 중간 합류 시각들(tickMs의 배수) */
  joins?: number[]
  /** 표본 시각마다(본 수신 시작 뒤) */
  onStep(t: number, main: LiveFeed, joins: { at: number; feed: LiveFeed }[]): void
}

/**
 * 가짜 시계로 재생한다. 각 표본 시각 t에서: 시계 진행(타이머) → t가 틱이면 Delta → 하트비트 → 시작 · 합류 → (동기화 중이면 Snapshot 응답 처리) → onStep.
 * Snapshot 앞의 Delta도 틱마다 번호를 쓰므로 streamSeq는 정책과 무관하게 같은 방식으로 는다.
 */
export async function driveReplay(o: DriveOptions): Promise<{ main: LiveFeed; joins: { at: number; feed: LiveFeed }[]; transport: ReplayTransport; clock: FakeClock }> {
  const { server, stepMs } = o
  const tick = server.tickMs
  if (o.start % tick !== 0 || tick % stepMs !== 0) throw new RangeError('start는 tickMs의 배수, stepMs는 tickMs의 약수여야 합니다')
  const first = Math.min(o.start, ...[...server.firstTicks()].map((k) => k * tick))
  const clock = new FakeClock(first)
  const transport = new ReplayTransport(server, clock)
  const main = o.makeFeed(transport, clock)
  const joins: { at: number; feed: LiveFeed }[] = []
  const joinAt = new Set(o.joins ?? [])
  for (let t = first; t <= o.end; t += stepMs) {
    clock.advance(t - clock.now())
    if (t % tick === 0) {
      const d = server.tick(t)
      if (d) transport.broadcast(d)
      if (t % server.heartbeatMs === 0 && transport.connections) transport.broadcast(server.heartbeat(t))
    }
    if (t === o.start) {
      main.start()
      await flush()
    }
    if (joinAt.has(t)) {
      const f = o.makeFeed(transport, clock)
      f.start()
      joins.push({ at: t, feed: f })
      await flush()
    }
    if (t < o.start) continue
    // 동기화 중인 수신 모듈이 있으면 Snapshot 응답(마이크로태스크)을 먼저 처리한다(멈춘 합류 모듈은 제외)
    if (!main.isLive || joins.some((j) => !j.feed.isLive && j.feed.state !== 'stopped')) await flush()
    o.onStep(t, main, joins)
  }
  return { main, joins, transport, clock }
}
