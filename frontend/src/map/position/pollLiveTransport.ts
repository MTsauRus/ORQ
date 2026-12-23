// FIX-1111 실시간 위치 폴링 전송 — SSE 대신 1초마다 GET /api/v1/live/poll?since=… 로 그 뒤 이벤트를 받아 LiveFeed에 Delta로 넘긴다.
// 왜: SSE는 stream과 snapshot이 같은 api(같은 streamId · 순번)에 붙어야 이어지는데, api가 여러 대(S1 · S2)면 LB가 둘을 다른 api로
// 보내 화면이 Snapshot을 계속 다시 받았다. 폴링은 요청마다 끝나 상태가 없으므로 어느 api가 답해도 된다.
// - streamId · 스트림 순번 · 차량별 순번은 이 전송이 연결(open)마다 새로 매긴다 → LiveFeed는 api가 바뀌어도 한 스트림으로 본다.
// - 같은 줄(eventId)은 한 번만 넘긴다. since는 직전 응답 serverTime에서 overlapMs(0.5초)만큼 겹쳐 물어 api 사이 시계 · 소비 차이를 덮는다.
// - 서버가 reset(이어 줄 수 없음)이면 resync-required → LiveFeed가 Snapshot부터 다시 맞춘다.
// - 위치는 그대로 LiveFeed → 표시 지연(displayDelay) → 계산기(live.ts)가 레일을 따라 민다. 1초 묶음이라 표시 지연이 1초 이상이어야 부드럽다.
import type { LiveDelta, LiveSnapshot, LiveStreamMessage, LiveWireEvent } from './liveContract.ts'
import type { LiveTransport } from './liveFeed.ts'
import { LiveHttpError, LIVE_SNAPSHOT_PATH } from './sseLiveTransport.ts'
import { decodePoll, v02Codec } from './liveWireCodec.ts'

export const LIVE_POLL_PATH = '/api/v1/live/poll'

export interface PollLiveTransportOptions {
  baseUrl?: string
  pollPath?: string
  snapshotPath?: string
  /** 폴링 간격(ms) — 직전 응답을 받은 뒤부터 잰다(요청이 겹치지 않게) */
  intervalMs?: number
  /** since를 이만큼 앞당겨 묻는다(ms). 같은 줄은 eventId로 거른다 */
  overlapMs?: number
  /** 연속 실패가 이만큼이면 끊김으로 알린다(LiveFeed가 지수 대기 뒤 다시 연결) */
  maxFailures?: number
  /** 요청 하나의 제한 시간(ms) */
  timeoutMs?: number
  /** 같은 줄 판정에 eventId를 기억하는 시간(ms) — overlapMs보다 넉넉히 */
  seenKeepMs?: number
  fetch?: typeof fetch
  setTimeout?: (fn: () => void, ms: number) => unknown
  clearTimeout?: (h: unknown) => void
  now?: () => number
}

interface PollConn {
  streamId: string
  /** 마지막으로 넘긴 Delta 순번(스트림) */
  seq: number
  /** 차량별 마지막 순번 */
  vehicleSeq: Map<string, number>
  /** 넘긴 eventId → 기억한 시각(로컬 ms) */
  seen: Map<string, number>
  /** Snapshot을 받아 맞춘 뒤에만 Delta를 넘긴다(그 전에는 하트비트만) */
  synced: boolean
  /** Snapshot으로 맞출 때마다 +1. 그 전에 보낸 폴링의 응답(옛 since)은 이벤트 · reset을 쓰지 않는다 */
  syncGen: number
  /** 다음 since(직전 응답 serverTime) */
  since: number
  failures: number
  timer: unknown
  abort: AbortController | null
  done: boolean
}

let connCounter = 0

export class PollLiveTransport implements LiveTransport {
  private readonly base: string
  private readonly pollPath: string
  private readonly snapshotPath: string
  private readonly intervalMs: number
  private readonly overlapMs: number
  private readonly maxFailures: number
  private readonly timeoutMs: number
  private readonly seenKeepMs: number
  private readonly doFetch: typeof fetch
  private readonly setT: (fn: () => void, ms: number) => unknown
  private readonly clearT: (h: unknown) => void
  private readonly now: () => number
  private conn: PollConn | null = null

  constructor(options: PollLiveTransportOptions = {}) {
    this.base = options.baseUrl ?? ''
    this.pollPath = options.pollPath ?? LIVE_POLL_PATH
    this.snapshotPath = options.snapshotPath ?? LIVE_SNAPSHOT_PATH
    this.intervalMs = options.intervalMs ?? 1000
    this.overlapMs = options.overlapMs ?? 500
    this.maxFailures = options.maxFailures ?? 3
    this.timeoutMs = options.timeoutMs ?? 5000
    this.seenKeepMs = options.seenKeepMs ?? 10_000
    this.doFetch = options.fetch ?? ((input, init) => globalThis.fetch(input, init))
    this.setT = options.setTimeout ?? ((fn, ms) => setTimeout(fn, ms))
    this.clearT = options.clearTimeout ?? ((h) => clearTimeout(h as ReturnType<typeof setTimeout>))
    this.now = options.now ?? (() => Date.now())
  }

  open(handlers: { message(m: LiveStreamMessage): void; closed(reason: string): void }): { close(): void } {
    this.stop(this.conn)
    const conn: PollConn = {
      streamId: `poll-${Date.now().toString(36)}-${++connCounter}`,
      seq: 0,
      vehicleSeq: new Map(),
      seen: new Map(),
      synced: false,
      syncGen: 0,
      since: 0,
      failures: 0,
      timer: null,
      abort: null,
      done: false,
    }
    this.conn = conn
    const tick = async () => {
      conn.timer = null
      if (conn.done) return
      const reason = await this.pollOnce(conn, handlers)
      if (conn.done) return
      if (reason) {
        this.stop(conn)
        handlers.closed(reason)
        return
      }
      conn.timer = this.setT(() => void tick(), this.intervalMs)
    }
    conn.timer = this.setT(() => void tick(), 0)
    return { close: () => this.stop(conn) }
  }

  /** 한 번 묻고 결과를 넘긴다. 끊김으로 알릴 이유가 있으면 돌려준다 */
  private async pollOnce(conn: PollConn, handlers: { message(m: LiveStreamMessage): void }): Promise<string | null> {
    const ac = new AbortController()
    conn.abort = ac
    const timer = this.setT(() => ac.abort(), this.timeoutMs)
    let failure: string
    try {
      const synced = conn.synced
      const gen = conn.syncGen
      const since = synced && conn.since > 0 ? Math.max(1, conn.since - this.overlapMs) : 0
      const res = await this.doFetch(`${this.base}${this.pollPath}?since=${since}`, { headers: { Accept: 'application/json' }, cache: 'no-store', signal: ac.signal })
      const text = await res.text()
      if (conn.done) return null
      if (res.ok) {
        conn.failures = 0
        // 요청을 보낸 뒤 Snapshot으로 다시 맞췄으면(세대가 바뀜) 이 응답은 옛 since 기준이라 살아 있음만 알린다
        this.deliver(conn, decodePoll(text), handlers, synced && gen === conn.syncGen)
        return null
      }
      failure = `http-${res.status}`
    } catch (e) {
      if (conn.done) return null
      failure = e instanceof Error && e.name === 'LiveContractError' ? 'contract' : 'network'
    } finally {
      this.clearT(timer)
      if (conn.abort === ac) conn.abort = null
    }
    // 잠깐의 실패(api 한 대 재시작 · LB 넘김)는 다음 차례에 다른 api가 답할 수 있어 바로 끊지 않는다
    return ++conn.failures >= this.maxFailures ? failure : null
  }

  private deliver(conn: PollConn, p: ReturnType<typeof decodePoll>, handlers: { message(m: LiveStreamMessage): void }, current: boolean) {
    if (!conn.synced || !current) {
      // Snapshot 전: 살아 있음만 알린다(LiveFeed가 Snapshot을 받는 동안 끊김으로 보지 않게)
      handlers.message({ type: 'heartbeat', streamId: conn.streamId, streamSeq: conn.seq, serverTime: p.serverTime })
      return
    }
    if (p.reset) {
      conn.synced = false
      handlers.message({ type: 'resync-required', streamId: conn.streamId, reason: 'poll-reset' })
      return
    }
    conn.since = p.serverTime
    const events = this.fresh(conn, p.events)
    if (events.length > 0) {
      conn.seq += 1
      const d: LiveDelta = { type: 'delta', streamId: conn.streamId, streamSeq: conn.seq, serverTime: p.serverTime, events }
      handlers.message(d)
    }
    handlers.message({ type: 'heartbeat', streamId: conn.streamId, streamSeq: conn.seq, serverTime: p.serverTime })
  }

  /** 처음 보는 줄만, 차량별 발생 시각 순으로 순번을 다시 매긴다 */
  private fresh(conn: PollConn, events: LiveWireEvent[]): LiveWireEvent[] {
    const now = this.now()
    for (const [id, t] of conn.seen) {
      if (now - t <= this.seenKeepMs) break // Map은 넣은 순서 — 처음으로 최근 것을 만나면 그 뒤도 최근
      conn.seen.delete(id)
    }
    const picked = events.filter((e) => {
      if (conn.seen.has(e.eventId)) return false
      conn.seen.set(e.eventId, now)
      return true
    })
    picked.sort((a, b) => (a.deviceId < b.deviceId ? -1 : a.deviceId > b.deviceId ? 1 : a.eventTime - b.eventTime || a.seq - b.seq))
    return picked.map((e) => {
      const seq = (conn.vehicleSeq.get(e.deviceId) ?? 0) + 1
      conn.vehicleSeq.set(e.deviceId, seq)
      return { ...e, seq }
    })
  }

  async snapshot(signal: AbortSignal): Promise<LiveSnapshot> {
    const res = await this.doFetch(this.base + this.snapshotPath, { headers: { Accept: 'application/json' }, cache: 'no-store', signal })
    const text = await res.text()
    if (!res.ok) {
      let code: string | null = null
      try {
        const body: unknown = JSON.parse(text)
        if (typeof body === 'object' && body !== null && typeof (body as { error?: unknown }).error === 'string') code = (body as { error: string }).error
      } catch {
        // JSON이 아닌 오류(프록시 502 등)는 상태 코드만
      }
      throw new LiveHttpError(res.status, code)
    }
    const s = v02Codec.decodeSnapshot(text)
    const conn = this.conn
    if (!conn || conn.done) return s
    // 이 연결의 번호로 바꿔 끼운다: 차량별 순번은 이벤트 수로 다시 매기고, 이 Snapshot에 든 줄은 다시 넘기지 않는다
    const now = this.now()
    conn.vehicleSeq.clear()
    conn.seen.clear()
    const vehicles = s.vehicles.map((v) => {
      const events = [...v.events].sort((a, b) => a.eventTime - b.eventTime || a.seq - b.seq).map((e, i) => {
        conn.seen.set(e.eventId, now)
        return { ...e, seq: i + 1 }
      })
      conn.vehicleSeq.set(v.deviceId, events.length)
      return { ...v, seq: events.length, events }
    })
    conn.since = s.serverTime
    conn.synced = true
    conn.syncGen += 1
    return { ...s, streamId: conn.streamId, streamSeq: conn.seq, vehicles }
  }

  private stop(conn: PollConn | null) {
    if (!conn || conn.done) return
    conn.done = true
    if (conn.timer !== null) this.clearT(conn.timer)
    conn.timer = null
    conn.abort?.abort()
    conn.abort = null
    if (this.conn === conn) this.conn = null
  }
}
