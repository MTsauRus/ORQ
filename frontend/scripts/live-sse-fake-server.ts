// DSH-514 실시간 위치 가짜 SSE 서버(Node 시험 전용 — 실제 서버 API가 아니다). 잠정 계약 v0.2의
//   GET /api/v1/live/snapshot(JSON) · GET /api/v1/live/stream(text/event-stream)
// 을 흉내 낸다. 차량 · 이벤트는 가짜 서버(MockLiveServer, 지어낸 맵 · 지어낸 차량)가 만들고, 이벤트 장애(중복 · 누락 · 순서 바뀜)는
// 가짜 전송(MockTransport)의 설정을 그대로 쓴다. 여기서는 네트워크 장애(소켓 끊김 · 정상 종료 · HTTP 오류 · 늦은 Snapshot ·
// 계약과 다른 응답 · 서버 재시작)를 더한다. 틱은 시험이 직접 돌린다(tick()) — 결과가 매번 같다.
import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http'
import type { AddressInfo } from 'node:net'

import type { LiveSnapshot, LiveStreamMessage, LiveWireEvent } from '../src/map/position/liveContract.ts'
import type { RailMapIndex } from '../src/map/railMapIndex.ts'
import { MockLiveServer, MockTransport } from './live-mock.ts'

export const STREAM_PATH = '/api/v1/live/stream'
export const SNAPSHOT_PATH = '/api/v1/live/snapshot'
/** FIX-1111 폴링(GET ?since=). 최근 POLL_WINDOW_MS 의 Delta 이벤트를 상태 없이 준다(Java LiveHub.poll 과 같은 규칙) */
export const POLL_PATH = '/api/v1/live/poll'
export const POLL_WINDOW_MS = 5000

interface StreamClient {
  id: number
  res: ServerResponse
  /** 이 연결로 보낸 메시지 수 */
  sent: number
}

export class FakeLiveSseServer {
  readonly index: RailMapIndex
  readonly count: number
  /** 지금 서버(재시작하면 바뀐다) */
  live: MockLiveServer
  /** 장애 설정(dropDeltas · duplicateDeltas · delayEvent · duplicateEvent · dropEvent · mute · staleSnapshot) */
  faults: MockTransport
  /** 스트림 응답 상태(200이 아니면 오류 JSON을 주고 닫는다) */
  streamStatus = 200
  /** Snapshot: auto(바로) · hold(release()까지 보류, 요청 시점 상태) · error(snapshotStatus로 실패) */
  snapshotMode: 'auto' | 'hold' | 'error' = 'auto'
  snapshotStatus = 503
  /** 스트림 응답 헤더를 releaseStreams()까지 보내지 않음(느린 서버 — Snapshot이 스트림 열림을 기다리는지 확인) */
  holdStreamHeaders = false
  /** 스트림 응답의 Content-Type(SSE가 아닌 응답 흉내) */
  streamContentType = 'text/event-stream'
  /** 다음 Delta 하나를 계약과 다른 JSON으로 보냄 */
  corruptNextDelta = false
  /** 요청 기록(경로 순서 — Snapshot이 스트림 열린 뒤에 오는지 확인) */
  readonly requests: string[] = []
  /** 지금까지 받은 스트림 연결 수 · 지금 열린 연결 */
  streamOpens = 0
  readonly clients = new Map<number, StreamClient>()
  /** 동시에 열려 있던 스트림 수의 최댓값(중복 연결 확인) */
  maxConcurrent = 0
  snapshotRequests = 0
  pollRequests = 0
  /** 폴링용 최근 Delta(서버 시각 · 이벤트) */
  private recentDeltas: { t: number; events: LiveWireEvent[] }[] = []
  /** DSH-530 ?snapshot=true 스트림에 첫 메시지로 보낸 Snapshot 수 */
  inlineSnapshots = 0
  /** DSH-530 false 면 옛 서버처럼 ?snapshot=true 를 무시하고 하트비트부터 보낸다 */
  inlineSupported = true
  private held: { res: ServerResponse; snap: LiveSnapshot }[] = []
  private heldStreams: ServerResponse[] = []
  private http: Server | null = null
  private seed: number
  private restarts = 0
  /** streamId 앞부분(개발용 실행은 프로세스마다 다르게 — 프로세스를 다시 띄우면 streamId가 바뀌어야 한다) */
  private readonly streamPrefix: string
  private clientSeq = 0

  constructor(index: RailMapIndex, count: number, seed = 1, streamPrefix = 'sse-stream') {
    this.index = index
    this.count = count
    this.seed = seed
    this.streamPrefix = streamPrefix
    this.live = new MockLiveServer(index, count, seed, `${streamPrefix}-1`)
    this.faults = this.bind(this.live)
  }

  /** 가짜 전송에 서버를 묶고, 전송이 넘기는 메시지를 열린 모든 연결로 보낸다 */
  private bind(server: MockLiveServer): MockTransport {
    const t = new MockTransport(server)
    t.open({
      message: (m) => {
        if (m.type === 'delta') {
          this.recentDeltas.push({ t: m.serverTime, events: m.events })
          while (this.recentDeltas.length > 0 && this.recentDeltas[0].t < m.serverTime - POLL_WINDOW_MS) this.recentDeltas.shift()
        }
        this.broadcast(m)
      },
      closed: () => {},
    })
    return t
  }

  /** port 0(기본)이면 빈 포트. 개발용 실행(live-sse-dev-server.ts)은 고정 포트를 준다 */
  async listen(port = 0): Promise<string> {
    this.http = createServer((req, res) => this.handle(req, res))
    // 연결을 다시 쓰지 않는다(끊김 시험이 소켓 하나를 정확히 끊도록)
    this.http.keepAliveTimeout = 1
    await new Promise<void>((r) => this.http!.listen(port, '127.0.0.1', r))
    return `http://127.0.0.1:${(this.http.address() as AddressInfo).port}`
  }

  async close(): Promise<void> {
    for (const c of this.clients.values()) c.res.destroy()
    this.clients.clear()
    for (const h of this.held) h.res.destroy()
    this.held = []
    for (const r of this.heldStreams) r.destroy()
    this.heldStreams = []
    const http = this.http
    this.http = null
    if (http) {
      http.closeAllConnections()
      await new Promise<void>((r) => http.close(() => r()))
    }
  }

  /** 서버 한 틱(0.2초분) — Delta(와 5틱마다 하트비트)를 장애 설정대로 보낸다 */
  tick() {
    return this.faults.tick()
  }

  /** 열린 모든 스트림의 소켓을 갑자기 끊는다(네트워크 오류) */
  dropConnections() {
    for (const c of this.clients.values()) c.res.socket?.destroy()
    this.clients.clear()
  }

  /** 열린 모든 스트림을 정상으로 끝낸다(서버가 닫음 · 배포) */
  endConnections() {
    for (const c of this.clients.values()) c.res.end()
    this.clients.clear()
  }

  /** 서버 재시작: 연결을 모두 끊고 새 streamId · 새 상태로 다시 시작(시각은 이어서) */
  restart() {
    this.dropConnections()
    const now = this.live.now
    this.live = new MockLiveServer(this.index, this.count, this.seed + 100 + this.restarts, `${this.streamPrefix}-${2 + this.restarts++}`)
    this.live.now = now
    this.faults = this.bind(this.live)
  }

  /** 서버가 이어 보낼 수 없다고 알림 */
  sendResyncRequired(reason: string) {
    this.broadcast({ type: 'resync-required', streamId: this.live.streamId, reason })
  }

  /** 보류한 Snapshot에 응답(요청 시점 상태) */
  release() {
    const h = this.held
    this.held = []
    for (const x of h) if (!x.res.destroyed) this.json(x.res, 200, x.snap)
  }

  /** 보류한 스트림에 응답 헤더를 보내 구독을 시작 */
  releaseStreams() {
    const r = this.heldStreams
    this.heldStreams = []
    for (const res of r) if (!res.destroyed) this.subscribe(res)
  }

  get heldStreamCount(): number {
    return this.heldStreams.length
  }

  get heldSnapshots(): number {
    return this.held.length
  }

  /** 열린 연결의 아직 내보내지 못한 바이트(0이면 다 보냄) */
  get unflushed(): number {
    let n = 0
    for (const c of this.clients.values()) n += c.res.writableLength
    return n
  }

  private broadcast(m: LiveStreamMessage) {
    let data = JSON.stringify(m)
    if (m.type === 'delta' && this.corruptNextDelta) {
      this.corruptNextDelta = false
      data = JSON.stringify({ ...m, streamSeq: 'not-a-number' })
    }
    const frame = `event: ${m.type}\ndata: ${data}\n\n`
    for (const c of this.clients.values()) {
      c.res.write(frame)
      c.sent++
    }
  }

  /** 계약 v0.2: 응답 헤더를 보내기 전에 구독을 등록하고, 바로 하트비트 하나 */
  private subscribe(res: ServerResponse, inline = false) {
    const client: StreamClient = { id: ++this.clientSeq, res, sent: 0 }
    this.clients.set(client.id, client)
    this.maxConcurrent = Math.max(this.maxConcurrent, this.clients.size)
    res.on('close', () => this.clients.delete(client.id))
    res.writeHead(200, { 'Content-Type': this.streamContentType, 'Cache-Control': 'no-cache, no-transform', 'X-Accel-Buffering': 'no' })
    if (inline) {
      // DSH-530 등록과 같은 순간의 Snapshot을 첫 메시지로(서버 LiveHub.subscribe(s, true)와 같은 순서)
      this.inlineSnapshots++
      res.write(`event: snapshot\ndata: ${JSON.stringify(this.live.snapshot())}\n\n`)
      client.sent++
      return
    }
    const hb: LiveStreamMessage = { type: 'heartbeat', streamId: this.live.streamId, streamSeq: this.live.streamSeq, serverTime: this.live.now }
    res.write(`event: heartbeat\ndata: ${JSON.stringify(hb)}\n\n`)
    client.sent++
  }

  private json(res: ServerResponse, status: number, body: unknown) {
    const text = JSON.stringify(body)
    res.writeHead(status, { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(text), Connection: 'close' })
    res.end(text)
  }

  private handle(req: IncomingMessage, res: ServerResponse) {
    const path = (req.url ?? '').split('?')[0]
    this.requests.push(path)
    if (req.method !== 'GET') return this.json(res, 405, { error: 'METHOD_NOT_ALLOWED', message: 'GET only' })
    if (path === SNAPSHOT_PATH) {
      this.snapshotRequests++
      if (this.snapshotMode === 'error') return this.json(res, this.snapshotStatus, { error: 'LIVE_WARMING_UP', message: 'fake: snapshot unavailable' })
      // 계약 v0.2: 요청 시점 상태(캐시 재사용 없음)
      const snap = this.faults.staleSnapshot ?? this.live.snapshot()
      this.faults.staleSnapshot = null
      if (this.snapshotMode === 'hold') {
        this.held.push({ res, snap })
        return
      }
      return this.json(res, 200, snap)
    }
    if (path === POLL_PATH) {
      this.pollRequests++
      const since = Number(new URL(req.url ?? '/', 'http://x').searchParams.get('since') ?? 0)
      const now = this.live.now
      const reset = !(since > 0) || since < now - POLL_WINDOW_MS
      const all = reset ? [] : this.recentDeltas.filter((d) => d.t > since && d.t <= now).flatMap((d) => d.events)
      // Java LiveHub 폴링 묶음과 같이 상태 송신 · 수신은 차량마다 마지막 것만(응답 크기)
      const last = new Map<string, number>()
      all.forEach((e, i) => { if (e.kind === 'status' || e.kind === 'heard') last.set(`${e.kind}|${e.deviceId}`, i) })
      const events = all.filter((e, i) => (e.kind !== 'status' && e.kind !== 'heard') || last.get(`${e.kind}|${e.deviceId}`) === i)
      return this.json(res, 200, { type: 'poll', streamId: this.live.streamId, serverTime: now, reset, events })
    }
    if (path === STREAM_PATH) {
      this.streamOpens++
      if (this.streamStatus !== 200) return this.json(res, this.streamStatus, { error: 'LIVE_UNAVAILABLE', message: 'fake: stream unavailable' })
      if (this.holdStreamHeaders) {
        this.heldStreams.push(res)
        return
      }
      return this.subscribe(res, this.inlineSupported && /[?&]snapshot=true(&|$)/.test(req.url ?? ''))
    }
    this.json(res, 404, { error: 'NOT_FOUND', message: 'fake server: unknown path' })
  }
}
