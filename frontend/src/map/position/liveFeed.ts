// 실시간 위치 스트림 수신(DSH-514). 서버 스트림(Snapshot + Delta)을 받아 순서 · 누락을 확인하고 LiveTracker에 넣는다.
// 서버 계약은 아직 없다 — 전송(LiveTransport)과 메시지 모양(liveContract.ts)을 바꿔 끼우면 이 파일은 그대로 쓴다.
// 화면 · 렌더러와 무관한 순수 모듈(시계 · 전송을 주입받는다). 런타임 import는 순수 모듈만(Node 검사 스크립트).
//
// 누락 없는 시작: 스트림을 먼저 열어 Delta를 쌓아 두고 → Snapshot(streamSeq = 반영된 마지막 Delta 순번)을 받아 계산기를 다시 세운 뒤
// → 쌓아 둔 Delta 중 streamSeq 다음 것부터 이어 붙인다. 쌓인 첫 Delta가 그보다 뒤면(사이가 비면) Snapshot을 다시 받는다.
// 누락 · 끊김이 보이면 조용히 이어 가지 않고 상태(state)를 바꾸고 Snapshot부터 다시 맞춘다.
import { DisplayDelay, EventDelayQueue, type DisplayDelayConfig } from './displayDelay.ts'
import { LiveTracker, type LiveConfig, type LivePosition } from './live.ts'
import { snapshotVehicleEvents, wireEventToPosition, type LiveDelta, type LiveSnapshot, type LiveStreamMessage, type LiveWireEvent } from './liveContract.ts'
import type { PositionEvent } from './normalize.ts'
import type { RailMapIndex } from '../railMapIndex.ts'

type HoistWireEvent = Extract<LiveWireEvent, { kind: 'hoist' }>
/** 표시 지연 중 들고 있을 호이스트 이벤트 수 상한(넘으면 가장 오래된 것부터 바로 부른다) */
const HOIST_QUEUE_MAX = 20_000

/** 화면 시각이 원하는 시각(지금 − D)보다 이만큼 넘게 앞서면 다시 잡는다(서버 시각이 뒤로 간 경우) */
const REANCHOR_MS = 2000
/** 서버 시각 추정에 쓰는 최근 메시지 범위(ms) */
const SERVER_OFFSET_WINDOW_MS = 10_000

/** 서버 연결. 실제 구현(SSE · WebSocket)과 시험용 가짜가 같은 모양을 따른다 */
export interface LiveTransport {
  /** 스트림을 연다. 메시지와 끊김은 handlers로 알린다 */
  open(handlers: { message(m: LiveStreamMessage): void; closed(reason: string): void }): { close(): void }
  /** 지금 처음 상태 */
  snapshot(signal: AbortSignal): Promise<LiveSnapshot>
  /**
   * DSH-530 Snapshot이 스트림 첫 메시지로만 오는 전송인지. 그러면 연결을 둔 채 Snapshot만 다시 받을 수 없으므로,
   * 다시 맞추기(누락 · 순서 문제 · Snapshot 실패)를 스트림째 다시 연결로 한다(늘어나는 간격 — 무한 반복하지 않게)
   */
  readonly snapshotInStream?: boolean
}

/** 시계 · 타이머(시험에서 가짜 시계로 바꾼다) */
export interface LiveClock {
  now(): number
  setTimeout(fn: () => void, ms: number): unknown
  clearTimeout(handle: unknown): void
}

export const systemClock: LiveClock = {
  now: () => Date.now(),
  setTimeout: (fn, ms) => setTimeout(fn, ms),
  clearTimeout: (h) => clearTimeout(h as ReturnType<typeof setTimeout>),
}

/** DSH-530 snapshotInStream: 이만큼(ms) 끊기지 않고 이어진 연결이었으면 다음 재연결 간격을 처음(reconnectBaseMs)부터 */
export const STABLE_LIVE_MS = 30_000

export interface LiveFeedConfig {
  /** 이 시간 동안 아무 메시지(하트비트 포함)도 없으면 끊긴 것으로 본다(ms) */
  heartbeatTimeoutMs: number
  /** 재연결 대기: base × 2^(시도-1), 최대 max(ms) */
  reconnectBaseMs: number
  reconnectMaxMs: number
  /** 차량별 순번이 비었을 때 늦게 올 이벤트를 기다리는 시간(ms) — 지나면 누락으로 보고 다시 맞춘다 */
  reorderWindowMs: number
  /** 차량별로 기다리며 들고 있을 이벤트 수 상한 — 넘으면 누락으로 본다 */
  reorderMaxEvents: number
  /** Snapshot을 기다리는 동안 쌓아 둘 Delta 수 상한 — 넘으면 다시 맞춘다 */
  maxBufferedDeltas: number
  /** 연결 하나에서 Snapshot을 다시 받는 횟수 상한 — 넘으면 연결부터 다시 */
  maxSnapshotRetries: number
  /** 차량의 마지막 이벤트가 서버 시각보다 이만큼 오래되면 '오래된 차량'(ms) */
  staleMs: number
}

export const DEFAULT_LIVE_FEED_CONFIG: Readonly<LiveFeedConfig> = {
  heartbeatTimeoutMs: 10_000,
  reconnectBaseMs: 1000,
  reconnectMaxMs: 30_000,
  reorderWindowMs: 2000,
  reorderMaxEvents: 64,
  maxBufferedDeltas: 2000,
  maxSnapshotRetries: 3,
  staleMs: 10_000,
}

/**
 * - idle: 시작 전 · connecting: 처음 연결 · syncing: Snapshot 기다림(처음)
 * - live: 정상(이때만 위치를 믿을 수 있다) · resyncing: 누락을 보고 다시 맞추는 중(이전 위치는 그대로 두되 믿지 않음)
 * - reconnecting: 끊겨 다시 연결 대기 · stopped: 끝
 */
export type LiveFeedState = 'idle' | 'connecting' | 'syncing' | 'live' | 'resyncing' | 'reconnecting' | 'stopped'

export interface LiveFeedStats {
  snapshots: number
  snapshotFailures: number
  deltas: number
  events: number
  /** 이미 반영한 순번(중복 전달) */
  duplicateEvents: number
  duplicateDeltas: number
  /** 순번이 비어 기다렸다가 채워져 순서대로 넣은 이벤트 */
  reorderedEvents: number
  /** 다시 맞춘 횟수와 이유별 */
  resyncs: number
  resyncReasons: Record<string, number>
  disconnects: number
  reconnects: number
  /** 끊긴 연결 · 지난 동기화에서 늦게 온 메시지(무시) */
  staleMessages: number
}

export interface VehicleFeedStatus {
  deviceId: string
  /** 반영한 마지막 차량별 순번 */
  seq: number
  /** 마지막 이벤트 시각(서버 기준 로그 시각) */
  lastEventTime: number
  /** 순번 빈틈 때문에 기다리는 이벤트 수 */
  pending: number
  /**
   * staleMs 넘게 이벤트가 없음. 기준은 보여 주는 시각({@link LiveFeed.displayedAt})과 화면에 반영된 마지막 발생 시각 — 표시 지연이 있으면
   * 서버 시각 − D이고 대기열의 이벤트는 빼므로, 지도의 무수신(계산기: 보여 주는 시각 − 마지막 수신 > offlineMs)과 같은 순간에 바뀐다
   */
  stale: boolean
}

interface VehicleSeq {
  seq: number
  lastEventTime: number
  pending: Map<number, LiveWireEvent>
  /** 빈틈이 생긴 시각(수신 기준). 없으면 null */
  gapSince: number | null
  /**
   * 표시 지연 표본 기준이 믿을 만한가: Snapshot에서 최근(상한 안) 소식이 있었거나, 받은 이벤트 중 지연이 상한 안인 것이 있었다.
   * 아니면(Snapshot에 없던 차량 · 오래 조용했던 차량) 상한을 넘는 지연의 이벤트는 표본에서 뺀다 — 서버가 빈 상태로 다시 뜬 뒤 에이전트 재전송이 기준이 되지 않게
   */
  fresh: boolean
}

/** 실시간 스트림 → 순서 · 누락 확인 → LiveTracker */
export class LiveFeed {
  readonly tracker: LiveTracker
  readonly config: LiveFeedConfig
  /** 표시 지연(displayDelay.ts). 꺼져 있으면 받은 이벤트를 바로 계산기에 넣는다(지금까지 동작) */
  readonly display: DisplayDelay
  readonly stats: LiveFeedStats = {
    snapshots: 0,
    snapshotFailures: 0,
    deltas: 0,
    events: 0,
    duplicateEvents: 0,
    duplicateDeltas: 0,
    reorderedEvents: 0,
    resyncs: 0,
    resyncReasons: {},
    disconnects: 0,
    reconnects: 0,
    staleMessages: 0,
  }
  private _state: LiveFeedState = 'idle'
  private readonly transport: LiveTransport
  private readonly clock: LiveClock
  private readonly listeners = new Set<(s: LiveFeedState) => void>()
  private readonly vehicles = new Map<string, VehicleSeq>()
  /** 연결 세대 — 끊긴 연결의 늦은 메시지를 가린다 */
  private gen = 0
  /** 동기화 세대 — 지난 Snapshot 응답을 가린다 */
  private sync = 0
  private conn: { close(): void } | null = null
  private snapshotAbort: AbortController | null = null
  private buffer: LiveDelta[] = []
  private streamId: string | null = null
  private streamSeq = 0
  private snapshotRetries = 0
  private attempts = 0
  /** DSH-530 snapshotInStream: 마지막으로 Snapshot을 맞춘 시각(이만큼 안정적으로 이어졌을 때만 재연결 간격을 처음으로 되돌린다) */
  private liveSince: number | null = null
  private heartbeatTimer: unknown = null
  private reconnectTimer: unknown = null
  private gapTimer: unknown = null
  /** 서버 시각 추정: 마지막 메시지의 서버 시각 − 받은 시각 */
  private serverOffset = 0
  /** 표시 지연을 켰을 때: 아직 계산기에 넣지 않은 이벤트(발생 시각순)와 마지막으로 보여 준 시각 */
  private readonly delayQueue = new EventDelayQueue()
  /**
   * DSH-531: 이재 호이스트 이벤트(hoist)를 받을 곳 — 위치 계산과 따로 3D 견학이 쓴다. 표시 지연이 켜져 있으면 위치와 같은 지연으로,
   * 발생 시각이 보여 주는 시각(displayedAt) 이하가 될 때 발생 시각순으로 부른다(위치 이벤트와 함께 꺼냄 — 호이스트가 차량보다 D만큼 앞서지 않게).
   * 꺼져 있으면 받는 대로 바로
   */
  onHoist: ((e: HoistWireEvent) => void) | null = null
  /** 표시 지연 중 아직 부르지 않은 호이스트 이벤트(발생 시각순) */
  private hoistQueue: HoistWireEvent[] = []
  private displayT = -Infinity
  private lastDelay = 0
  /** 첫 Snapshot으로 서버 시각을 알았는가 — 그 전에는 브라우저 시계뿐이라 화면 시각을 정하지 않는다 */
  private displaySynced = false
  /** 첫 Snapshot을 받은 시각(브라우저 시계) — 첫 추정을 기다리는 보류 시간 기준 */
  private syncedAt = Number.NaN
  /** 서버 시각 추정용 최근 10초 (받은 시각, serverTime − 받은 시각) — 가장 큰 값(가장 덜 늦게 처리된 메시지)을 쓴다 */
  private offsets: [number, number][] = []

  constructor(
    index: RailMapIndex,
    transport: LiveTransport,
    options: { feed?: Partial<LiveFeedConfig>; tracker?: Partial<LiveConfig>; clock?: LiveClock; display?: Partial<DisplayDelayConfig> } = {},
  ) {
    this.tracker = new LiveTracker(index, options.tracker)
    this.display = new DisplayDelay(options.display)
    this.transport = transport
    this.clock = options.clock ?? systemClock
    this.config = { ...DEFAULT_LIVE_FEED_CONFIG, ...options.feed }
    for (const [k, v] of Object.entries(this.config)) if (!Number.isFinite(v) || v < 0) throw new RangeError(`LiveFeedConfig.${k}는 0 이상의 수여야 합니다: ${v}`)
  }

  get state(): LiveFeedState {
    return this._state
  }

  /** live일 때만 위치를 믿을 수 있다 */
  get isLive(): boolean {
    return this._state === 'live'
  }

  onState(fn: (s: LiveFeedState) => void): () => void {
    this.listeners.add(fn)
    return () => this.listeners.delete(fn)
  }

  start(): void {
    if (this._state !== 'idle' && this._state !== 'stopped') return
    this.connect('connecting')
  }

  stop(): void {
    this.teardown()
    this.delayQueue.clear()
    this.tracker.clearPreviews()
    this.hoistQueue = []
    this.clock.clearTimeout(this.reconnectTimer)
    this.reconnectTimer = null
    this.setState('stopped')
  }

  /** 지금 위치(계산기 그대로). 상태가 live가 아니면 마지막으로 맞춘 상태 기준 — isLive로 함께 확인 */
  positionsAt(t: number): LivePosition[] {
    if (!this.display.enabled) return this.tracker.positionsAt(t)
    // 첫 Snapshot 전에는 계산기가 비어 있고 서버 시각도 모른다 — 브라우저 시계로 화면 시각을 고정하지 않게 기다린다
    if (!this.displaySynced) return []
    // 표시 지연: t − D 시점까지 발생한 이벤트만 계산기에 넣고 그 시점의 위치를 낸다(위치의 at = 보여 주는 시각). 화면 시각은 뒤로 가지 않는다
    const shown = this.advanceDisplay(t)
    // 첫 지연 추정 전(startup snapshot · hold): 잠깐(startupHoldMs) 위치를 내지 않는다 — D를 모른 채 보여 주면 예측 상한에 걸린다.
    // 그 뒤에도 추정이 없으면(수집이 멈춤 · 모든 차량이 오래 조용함) D = 상한으로 보여 준다 — 마지막 위치를 무수신으로라도 보이게
    const st = this.display.config.startup
    if ((st === 'snapshot' || st === 'hold') && !this.display.ready && this.clock.now() - this.syncedAt < this.display.config.startupHoldMs) return []
    return this.tracker.positionsAt(shown)
  }

  /** 보여 주는 시각을 t − D로(뒤로 가지 않게) 옮기고 그때까지 발생한 이벤트를 계산기에 넣는다 */
  private advanceDisplay(t: number): number {
    this.lastDelay = this.display.delayAt(this.clock.now())
    const want = t - this.lastDelay
    // 다시 잡는 경우(한 번 뒤로 갈 수 있음): 처음 D가 정해짐, 화면 시각이 원하는 시각보다 크게 앞섬(서버 시각이 뒤로 감 · 시계 보정).
    // 그 밖에는 뒤로 가지 않는다(slew로 D가 천천히 늘면 화면 시각이 느리게 흐를 뿐)
    if (this.display.consumeJump() || this.displayT > want + REANCHOR_MS) this.displayT = want
    else this.displayT = Math.max(this.displayT, want)
    const hq = this.hoistQueue
    this.delayQueue.drainUntil(this.displayT, (e) => {
      // 호이스트와 위치를 발생 시각순으로 섞어 꺼낸다
      if (hq.length && hq[0].eventTime <= e.t) this.drainHoists(e.t)
      this.tracker.ingest(e)
    })
    if (hq.length) this.drainHoists(this.displayT)
    return this.displayT
  }

  /** 발생 시각이 t 이하인 호이스트 이벤트를 시각순으로 onHoist에 */
  private drainHoists(t: number) {
    const hq = this.hoistQueue
    let i = 0
    while (i < hq.length && hq[i].eventTime <= t) i++
    if (i === 0) return
    const out = hq.splice(0, i)
    for (const h of out) this.onHoist?.(h)
  }

  /** 표시 지연 중: 호이스트 이벤트를 발생 시각순 대기열에(보통 맨 뒤) */
  private delayHoist(e: HoistWireEvent) {
    const hq = this.hoistQueue
    let i = hq.length
    while (i > 0 && hq[i - 1].eventTime > e.eventTime) i--
    hq.splice(i, 0, e)
    if (hq.length > HOIST_QUEUE_MAX) this.onHoist?.(hq.shift()!)
  }

  /** 지금 쓰는 표시 지연(ms) — 꺼져 있으면 0, 첫 추정 전(auto)이면 NaN('추정 중'). 마지막 positionsAt 기준 */
  get displayDelayMs(): number {
    if (!this.display.enabled) return 0
    // 화면 시각이 정해지기 전(첫 Snapshot 전)에는 lastDelay가 아직 0 — 고정 모드라도 '없음'으로 보이지 않게 추정 중
    return this.display.ready && this.displaySynced ? this.lastDelay : Number.NaN
  }

  /** 계산기에 아직 넣지 않고 기다리는 이벤트 수(표시 지연) */
  get delayedEvents(): number {
    return this.delayQueue.size
  }

  /**
   * 지금 화면이 보여 주는 시각(ms). 표시 지연이 켜져 있고 화면 시각이 정해졌으면 그 시각(서버 시각 − D, 마지막 positionsAt 기준),
   * 아니면 서버 시각. 위치 · 운행 상태 · 무수신을 모두 이 시각 기준으로 맞춘다
   */
  get displayedAt(): number {
    return this.display.enabled && this.displaySynced && Number.isFinite(this.displayT) ? this.displayT : this.serverNow()
  }

  /** 서버 시각 추정(마지막 메시지 기준) */
  serverNow(): number {
    return this.clock.now() + this.serverOffset
  }

  vehicleStatus(deviceId: string): VehicleFeedStatus | null {
    const v = this.vehicles.get(deviceId)
    return v ? this.statusOf(deviceId, v) : null
  }

  /** staleMs 넘게 이벤트가 없는 차량 */
  staleVehicles(): VehicleFeedStatus[] {
    const out: VehicleFeedStatus[] = []
    for (const [id, v] of this.vehicles) {
      const s = this.statusOf(id, v)
      if (s.stale) out.push(s)
    }
    return out
  }

  get vehicleCount(): number {
    return this.vehicles.size
  }

  private statusOf(deviceId: string, v: VehicleSeq): VehicleFeedStatus {
    // 표시 지연 중이면 대기열에 아직 있는(화면에 안 나온) 이벤트는 빼고, 계산기에 넣은 마지막 발생 시각으로 본다 — 지도 무수신과 같은 값
    const shown = this.display.enabled ? this.tracker.lastHeardOf(deviceId) ?? v.lastEventTime : v.lastEventTime
    return { deviceId, seq: v.seq, lastEventTime: v.lastEventTime, pending: v.pending.size, stale: this.displayedAt - shown > this.config.staleMs }
  }

  private setState(s: LiveFeedState) {
    if (this._state === s) return
    this._state = s
    for (const fn of this.listeners) fn(s)
  }

  // ---------------------------------------------------------------- 연결
  private connect(state: 'connecting' | 'reconnecting') {
    this.teardown()
    const gen = ++this.gen
    this.setState(state)
    this.snapshotRetries = 0
    this.conn = this.transport.open({
      message: (m) => this.onMessage(gen, m),
      closed: (reason) => {
        if (gen === this.gen) this.drop(reason)
      },
    })
    this.armHeartbeat(gen)
    this.beginSync(gen, state === 'connecting' ? 'syncing' : 'resyncing')
  }

  private teardown() {
    this.gen++
    this.sync++
    this.snapshotAbort?.abort()
    this.snapshotAbort = null
    this.conn?.close()
    this.conn = null
    this.buffer = []
    this.clock.clearTimeout(this.heartbeatTimer)
    this.clock.clearTimeout(this.gapTimer)
    this.heartbeatTimer = this.gapTimer = null
  }

  /** 끊김: 연결을 닫고 늘어나는 간격으로 다시 연결(그때 Snapshot부터) */
  private drop(reason: string) {
    if (this._state === 'stopped') return
    this.teardown()
    this.stats.disconnects++
    this.count(`disconnect:${reason}`)
    // DSH-530 snapshotInStream 이면 다시 맞추기도 재연결이라, Snapshot을 받자마자 간격을 되돌리면 "연결 → Snapshot → 곧 다시 맞추기"가
    // 1초 간격으로 끝없이 돈다. STABLE_LIVE_MS 동안 이어졌을 때만 처음 간격으로
    if (this.transport.snapshotInStream && this.liveSince !== null && this.clock.now() - this.liveSince >= STABLE_LIVE_MS) this.attempts = 0
    this.liveSince = null
    this.attempts++
    const delay = Math.min(this.config.reconnectMaxMs, this.config.reconnectBaseMs * 2 ** (this.attempts - 1))
    this.setState('reconnecting')
    this.clock.clearTimeout(this.reconnectTimer)
    this.reconnectTimer = this.clock.setTimeout(() => {
      this.reconnectTimer = null
      this.stats.reconnects++
      this.connect('reconnecting')
    }, delay)
  }

  private armHeartbeat(gen: number) {
    this.clock.clearTimeout(this.heartbeatTimer)
    this.heartbeatTimer = this.clock.setTimeout(() => {
      if (gen === this.gen) this.drop('heartbeat-timeout')
    }, this.config.heartbeatTimeoutMs)
  }

  private count(reason: string) {
    this.stats.resyncReasons[reason] = (this.stats.resyncReasons[reason] ?? 0) + 1
  }

  // ---------------------------------------------------------------- 동기화
  /** Delta를 쌓기 시작하고 Snapshot을 요청한다 */
  private beginSync(gen: number, state: 'syncing' | 'resyncing') {
    const sync = ++this.sync
    this.setState(state)
    this.buffer = []
    this.clock.clearTimeout(this.gapTimer)
    this.gapTimer = null
    this.snapshotAbort?.abort()
    const ac = new AbortController()
    this.snapshotAbort = ac
    this.transport.snapshot(ac.signal).then(
      (s) => {
        if (gen === this.gen && sync === this.sync) this.applySnapshot(gen, s)
      },
      () => {
        if (gen !== this.gen || sync !== this.sync) return
        this.stats.snapshotFailures++
        this.retrySnapshot(gen, 'snapshot-failed')
      },
    )
  }

  private retrySnapshot(gen: number, reason: string) {
    if (this.transport.snapshotInStream) {
      this.drop(reason)
      return
    }
    this.count(reason)
    if (++this.snapshotRetries > this.config.maxSnapshotRetries) {
      this.drop('snapshot-retries')
      return
    }
    this.beginSync(gen, this._state === 'syncing' ? 'syncing' : 'resyncing')
  }

  /** 누락 · 순서 문제를 보면: 연결은 두고 Snapshot부터 다시(그동안 상태는 resyncing) */
  private resync(reason: string) {
    this.stats.resyncs++
    if (this.transport.snapshotInStream) {
      this.drop(reason)
      return
    }
    this.count(reason)
    this.beginSync(this.gen, 'resyncing')
  }

  private applySnapshot(gen: number, s: LiveSnapshot) {
    // 쌓아 둔 Delta 중 Snapshot 뒤의 것만, 순번순 · 중복 없이
    const after = new Map<number, LiveDelta>()
    for (const d of this.buffer) {
      if (d.streamId !== s.streamId) continue
      if (d.streamSeq > s.streamSeq) after.set(d.streamSeq, d)
    }
    const queue = [...after.values()].sort((a, b) => a.streamSeq - b.streamSeq)
    for (let i = 0; i < queue.length; i++) {
      if (queue[i].streamSeq !== s.streamSeq + 1 + i) {
        // Snapshot과 쌓인 Delta 사이가 비었다 — 이어 붙이면 그 사이 이벤트가 빠진다
        this.retrySnapshot(gen, 'snapshot-delta-gap')
        return
      }
    }
    this.buffer = []
    this.snapshotAbort = null
    this.tracker.reset()
    // 표시 지연 대기열의 옛 이벤트는 Snapshot이 이미 반영했다
    this.delayQueue.clear()
    this.vehicles.clear()
    const sameStream = this.streamId === s.streamId
    this.streamId = s.streamId
    this.streamSeq = s.streamSeq
    // 서버 시각 추정: 같은 스트림의 다시 맞춤이면 최근 메시지 값을 지우지 않고 이 Snapshot 값을 더한다 — Snapshot은 전달 · 해석 시간만큼 늦어
    // 값이 작아서, 지우면 서버 시각이 그만큼 뒤로 갔다가 다음 메시지에 튄다. 스트림이 바뀌면(서버 재시작 · 다른 서버) 새로 시작
    const now0 = this.clock.now()
    if (sameStream) this.offsets.push([now0, s.serverTime - now0])
    else this.offsets = [[now0, s.serverTime - now0]]
    this.serverOffset = Math.max(...this.offsets.map((o) => o[1]))
    const maxMs = this.display.config.maxMs
    if (this.display.enabled) {
      if (!this.displaySynced) this.syncedAt = this.clock.now()
      // 첫 지연 추정(startup snapshot): 차량별 (서버 시각 − 마지막 발생 시각)로 임시 추정 — 같은 서버 시계끼리라 브라우저 시계 차이와 무관하다.
      // 상한보다 오래 소식이 없는 차량(정지 · 끊김)은 지금 수집 지연이 아니라 뺀다
      if (this.display.config.startup === 'snapshot' && !this.display.ready) this.display.seed(this.clock.now(), s.vehicles.map((v) => s.serverTime - v.lastEventTime))
      // 화면 시각: 처음 · 스트림이 바뀜 · 원하는 시각보다 크게 앞섬이면 이 서버 시각 기준으로 다시 잡는다(앞선 시계로 잡힌 값이 남지 않게).
      // 같은 스트림의 다시 맞춤이면 뒤로 가지 않는다
      this.lastDelay = this.display.delayAt(this.clock.now())
      const want = this.serverNow() - this.lastDelay
      this.displayT = !this.displaySynced || !sameStream || this.displayT > want + REANCHOR_MS ? want : Math.max(this.displayT, want)
    }
    this.displaySynced = true
    for (const v of s.vehicles) {
      const events = snapshotVehicleEvents(v)
      if (!this.display.enabled) for (const e of events) this.tracker.ingest(e)
      else {
        // 보여 주는 시각보다 새 Snapshot 이벤트는 대기열로(앞으로 튀었다 멈추지 않게). 다만 차량이 보이도록 첫 위치 관측까지는 바로 넣는다
        let cut = -1
        for (let i = 0; i < events.length; i++) if (events[i].t <= this.displayT) cut = i
        const firstObs = events.findIndex((e) => e.k === 'status' || e.k === 'through' || e.k === 'arrival' || e.k === 'at-node')
        if (firstObs > cut) cut = firstObs
        events.forEach((e, i) => (i <= cut ? this.tracker.ingest(e) : this.delay(e)))
      }
      const lag = s.serverTime - v.lastEventTime
      this.vehicles.set(v.deviceId, { seq: v.seq, lastEventTime: v.lastEventTime, pending: new Map(), gapSince: null, fresh: lag >= 0 && lag <= maxMs })
    }
    this.stats.snapshots++
    this.snapshotRetries = 0
    if (this.transport.snapshotInStream) this.liveSince = this.clock.now()
    else this.attempts = 0
    this.setState('live')
    for (const d of queue) {
      this.applyDelta(d)
      if (this._state !== 'live') return
    }
  }

  // ---------------------------------------------------------------- 메시지
  private onMessage(gen: number, m: LiveStreamMessage) {
    if (gen !== this.gen) {
      this.stats.staleMessages++
      return
    }
    this.armHeartbeat(gen)
    if ('serverTime' in m) {
      // 서버 시각 = 최근 10초 메시지 중 가장 덜 늦게 처리된 것 기준 — 메인 스레드가 멈추거나(백그라운드 탭) 메시지가 몰려 늦게 처리돼도
      // 서버 시각 추정이 뒤로 끌려가 화면 시각을 다시 잡지 않게(Snapshot 때는 그 값으로 새로 시작)
      const now = this.clock.now()
      this.offsets.push([now, m.serverTime - now])
      while (this.offsets.length > 1 && now - this.offsets[0][0] > SERVER_OFFSET_WINDOW_MS) this.offsets.shift()
      let best = -Infinity
      for (const [, o] of this.offsets) if (o > best) best = o
      this.serverOffset = best
    }
    if (this._state !== 'live') {
      // Snapshot을 기다리는 중: Delta만 쌓는다(하트비트는 살아 있음 확인뿐)
      if (m.type === 'delta') {
        this.buffer.push(m)
        if (this.buffer.length > this.config.maxBufferedDeltas) this.resync('buffer-overflow')
      } else if (m.type === 'resync-required') this.resync(`server:${m.reason}`)
      return
    }
    if (m.type === 'resync-required') {
      this.resync(`server:${m.reason}`)
      return
    }
    if (m.streamId !== this.streamId) {
      this.resync('stream-changed')
      return
    }
    if (m.type === 'heartbeat') {
      // 하트비트가 알려 준 마지막 순번까지 받지 못했으면 그 사이 Delta가 빠졌다
      if (m.streamSeq > this.streamSeq) this.resync('heartbeat-gap')
      return
    }
    this.applyDelta(m)
  }

  private applyDelta(d: LiveDelta) {
    if (d.streamSeq <= this.streamSeq) {
      this.stats.duplicateDeltas++
      return
    }
    if (d.streamSeq !== this.streamSeq + 1) {
      this.resync('delta-gap')
      return
    }
    this.streamSeq = d.streamSeq
    this.stats.deltas++
    for (const e of d.events) {
      this.applyEvent(e)
      if (this._state !== 'live') return
    }
    // 화면이 위치를 묻지 않는 동안(지도가 가려짐 등)에도 대기열이 D 분량 이상 쌓이지 않게 함께 옮긴다
    if (this.display.enabled) this.advanceDisplay(this.serverNow())
  }

  private applyEvent(e: LiveWireEvent) {
    this.stats.events++
    let v = this.vehicles.get(e.deviceId)
    if (!v) {
      // Snapshot 뒤 처음 나타난 차량: 순번 1부터 와야 한다
      v = { seq: 0, lastEventTime: -Infinity, pending: new Map(), gapSince: null, fresh: false }
      this.vehicles.set(e.deviceId, v)
    }
    if (e.seq <= v.seq || v.pending.has(e.seq)) {
      this.stats.duplicateEvents++
      return
    }
    if (e.seq > v.seq + 1) {
      // 앞 순번이 아직 안 옴: 잠깐 들고 기다린다
      v.pending.set(e.seq, e)
      if (v.gapSince === null) v.gapSince = this.clock.now()
      if (v.pending.size > this.config.reorderMaxEvents) this.resync('event-gap')
      else this.armGapCheck()
      return
    }
    this.ingest(v, e)
    // 기다리던 다음 순번들을 이어 넣는다
    let next = v.pending.get(v.seq + 1)
    while (next) {
      v.pending.delete(next.seq)
      this.stats.reorderedEvents++
      this.ingest(v, next)
      next = v.pending.get(v.seq + 1)
    }
    if (v.pending.size === 0) v.gapSince = null
  }

  private ingest(v: VehicleSeq, e: LiveWireEvent) {
    if (e.kind === 'hoist') {
      if (this.display.enabled) this.delayHoist(e)
      else this.onHoist?.(e)
    }
    const p = wireEventToPosition(e)
    if (this.display.enabled) {
      this.delay(p)
      // 지연 표본: 그 차량이 받은 가장 새로운 발생 시각보다 크게 이른 이벤트(재전송 · 서버 중복 기억 밖)는 지금 수집 지연이 아니다.
      // 기준(lastEventTime)은 Snapshot에 있던 차량이면 Snapshot마다 서버 값으로 다시 잡힌다(재연결 · 서버 재시작 뒤 옛 재전송을 새 것으로 보지 않음).
      // 기준이 없거나 오래된 차량(fresh 아님)은 상한 안 지연의 이벤트를 받을 때까지 상한을 넘는 지연을 표본에서 뺀다(빈 상태로 다시 뜬 서버 + 재전송)
      const lag = this.serverNow() - e.eventTime
      const maxMs = this.display.config.maxMs
      if (e.eventTime >= v.lastEventTime - this.display.config.reorderToleranceMs && (v.fresh || lag <= maxMs)) this.display.observe(this.clock.now(), lag)
      if (lag <= maxMs) v.fresh = true
    } else this.tracker.ingest(p)
    v.seq = e.seq
    if (e.eventTime > v.lastEventTime) v.lastEventTime = e.eventTime
  }

  /**
   * 표시 지연 대기열에 넣는다. 계산기에도 미리 알려 준다(preview) — 보여 주는 시각 T 직후 관측이 이미 와 있으므로 T 위치를 앞뒤 관측 사이
   * 보간으로 낸다(미는 추정이 앞서 갔다 뒤로 돌아오지 않게). 계산기 상태는 T가 지날 때 drainUntil → ingest로만 바뀐다
   */
  private delay(e: PositionEvent) {
    this.delayQueue.push(e)
    this.tracker.preview(e)
  }

  /** 빈틈을 기다린 시간이 reorderWindowMs를 넘은 차량이 있으면 누락으로 보고 다시 맞춘다 */
  private armGapCheck() {
    if (this.gapTimer !== null) return
    const gen = this.gen
    this.gapTimer = this.clock.setTimeout(() => {
      this.gapTimer = null
      if (gen !== this.gen || this._state !== 'live') return
      const now = this.clock.now()
      let waiting = false
      for (const v of this.vehicles.values()) {
        if (v.gapSince === null) continue
        if (now - v.gapSince >= this.config.reorderWindowMs) {
          this.resync('event-gap')
          return
        }
        waiting = true
      }
      if (waiting) this.armGapCheck()
    }, this.config.reorderWindowMs)
  }
}
