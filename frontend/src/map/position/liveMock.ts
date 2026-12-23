// DSH-514 실시간 스트림 가짜 서버(지어낸 차량 — 실제 로그 없음). 맵만 주어진 것(합성 맵 · 개발 서버에서는 실제 맵)을 쓴다.
// 가짜 서버(MockLiveServer)가 차량을 움직이며 임시 계약(liveContract.ts) 모양의 Delta · Snapshot을 만들고,
// 가짜 전송(MockTransport)이 중복 · 순서 바뀜 · 누락 · 끊김 · 늦은 Snapshot을 일부러 섞는다.
// 시뮬레이터 로그 구조(상태 송신 · 노드 통과 · 도착 · 주행 명령 · 통과 대기/허가)를 흉내 냈지만 값은 모두 지어냈다.
// Node 시험(scripts/live-mock.ts)과 개발 서버 전용 가짜 실시간 출처(devLiveSource.ts)가 같이 쓴다. 운영 빌드에는 들어가지 않는다
// (devLiveSource.ts를 개발 서버 + VITE_LIVE_MOCK=1일 때만 불러온다). 런타임 import 없음.
import type { LiveTransport } from './liveFeed.ts'
import type { LiveDelta, LiveSnapshot, LiveStreamMessage, LiveWireBody, LiveWireEvent, LiveWireVehicle } from './liveContract.ts'
import type { RailMapIndex } from '../railMapIndex.ts'

/** 결정적 난수(mulberry32) */
export function rng(seed: number): () => number {
  let a = seed >>> 0
  return () => {
    a = (a + 0x6d2b79f5) >>> 0
    let t = a
    t = Math.imul(t ^ (t >>> 15), t | 1)
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61)
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296
  }
}

export const TICK_MS = 200
export const MOCK_T0 = Date.UTC(2030, 0, 1)

interface MockVehicle {
  id: string
  link: number
  offset: number
  speed: number
  stopTicks: number
  /** 분기 노드에서 고를 다음 링크(주행 명령을 미리 보낸 것) */
  plannedNext: Map<number, number>
  waitNode: number | null
  silent: boolean
  seq: number
  lastEventTime: number
  /** Snapshot용 최근 이벤트 */
  lastStatus: LiveWireEvent | null
  lastPos: LiveWireEvent | null
  openWait: LiveWireEvent | null
  goCmds: LiveWireEvent[]
}

/** 가짜 서버: 0.2초마다 모든 차량을 움직이고 Delta 하나를 만든다 */
export class MockLiveServer {
  readonly index: RailMapIndex
  readonly streamId: string
  streamSeq = 0
  now = MOCK_T0
  /** 만든 모든 이벤트(시각순) — 기준 계산기에 그대로 넣어 비교한다 */
  readonly log: LiveWireEvent[] = []
  private readonly vehicles: MockVehicle[] = []
  private readonly random: () => number
  keepLog = true

  constructor(index: RailMapIndex, count: number, seed = 1, streamId = 'stream-1') {
    this.index = index
    this.streamId = streamId
    this.random = rng(seed)
    const n = index.map.links.length
    for (let i = 0; i < count; i++) {
      const link = index.map.links[Math.floor((i * n) / count) % n]
      this.vehicles.push({ id: `OHT-${String(i + 1).padStart(4, '0')}`, link: link.id, offset: 0, speed: 3000, stopTicks: 0, plannedNext: new Map(), waitNode: null, silent: false, seq: 0, lastEventTime: MOCK_T0, lastStatus: null, lastPos: null, openWait: null, goCmds: [] })
    }
  }

  get vehicleIds(): string[] {
    return this.vehicles.map((v) => v.id)
  }

  /** 다른 링크(나가는 링크가 있는 곳) 처음으로 옮긴다 — 막다른 노드에 닿았을 때 */
  private restart(v: MockVehicle) {
    const links = this.index.map.links
    for (let tries = 0; tries < links.length; tries++) {
      const l = links[Math.floor(this.random() * links.length)]
      if ((this.index.linksFrom.get(l.to) ?? []).length > 0) {
        v.link = l.id
        break
      }
    }
    v.offset = 0
    v.waitNode = null
    v.openWait = null
    v.plannedNext.clear()
  }

  /** 이 차량은 움직이지만 이벤트를 보내지 않는다(관측 중단) */
  silence(id: string, silent = true) {
    const v = this.vehicles.find((x) => x.id === id)!
    v.silent = silent
  }

  private emit(v: MockVehicle, out: LiveWireEvent[], body: LiveWireBody, source = 'SIDEA') {
    if (v.silent) return
    const e = { eventId: `${v.id}:${v.seq + 1}`, deviceId: v.id, seq: ++v.seq, eventTime: this.now, source, ...body } as LiveWireEvent
    v.lastEventTime = this.now
    switch (e.kind) {
      case 'status':
        v.lastStatus = e
        break
      case 'through':
      case 'arrival':
        v.lastPos = e
        break
      case 'pass-wait':
        v.openWait = e
        break
      case 'pass-ok':
        v.openWait = null
        break
      case 'go':
        v.goCmds.push(e)
        if (v.goCmds.length > 8) v.goCmds.shift()
        break
    }
    out.push(e)
    if (this.keepLog) this.log.push(e)
  }

  /** 링크에 올라설 때: 끝 노드가 분기면 갈래를 정해 주행 명령, 끝 노드가 7의 배수면 통과 대기 */
  private enter(v: MockVehicle, out: LiveWireEvent[]) {
    const l = this.index.linkById.get(v.link)!
    const outs = this.index.linksFrom.get(l.to) ?? []
    if (outs.length > 1) {
      const pick = outs[Math.floor(this.random() * outs.length)]
      v.plannedNext.set(l.to, pick.id)
      this.emit(v, out, { kind: 'go', fromNode: l.to, toNode: pick.to, stopNode: null }, 'SIDEB')
    }
    if (l.to % 7 === 0) {
      v.waitNode = l.to
      this.emit(v, out, { kind: 'pass-wait', linkId: l.id, node: l.to, by: 'zcu', holder: null, zcu: null })
    }
  }

  tick(): LiveDelta {
    this.now += TICK_MS
    const out: LiveWireEvent[] = []
    for (const v of this.vehicles) {
      const l = this.index.linkById.get(v.link)!
      if (v.stopTicks > 0) {
        v.stopTicks--
        this.emit(v, out, { kind: 'status', curNode: l.from, nextNode: l.from, remainMm: 0, speedMmS: 0, destNode: null })
        if (v.stopTicks === 0) this.enter(v, out)
        continue
      }
      if (v.waitNode !== null && l.to === v.waitNode && v.offset > l.length * 0.5) {
        this.emit(v, out, { kind: 'pass-ok', linkId: l.id, node: v.waitNode, waitMs: 300 })
        v.waitNode = null
      }
      v.offset += (v.speed * TICK_MS) / 1000
      let cur = this.index.linkById.get(v.link)!
      while (v.offset >= cur.length) {
        v.offset -= cur.length
        this.emit(v, out, { kind: 'through', linkId: cur.id, fromNode: cur.from, toNode: cur.to })
        const node = cur.to
        // 허가 기록 없이 대기 노드를 지나면 대기는 끝난 것(서버 처음 상태에도 넣지 않는다)
        if (v.waitNode === node) {
          v.waitNode = null
          v.openWait = null
        }
        const outs = this.index.linksFrom.get(node) ?? []
        const planned = v.plannedNext.get(node)
        v.plannedNext.delete(node)
        if (outs.length === 0) {
          // 막다른 노드(나가는 링크 없음, 실제 맵에 있을 수 있음): 도착으로 알리고 다른 링크 처음에서 다시 출발한다
          this.emit(v, out, { kind: 'arrival', node })
          this.restart(v)
          v.stopTicks = 5
          break
        }
        const nextId = planned ?? outs[0].id
        v.link = nextId
        cur = this.index.linkById.get(nextId)!
        if (this.random() < 0.03) {
          // 노드에 서서 잠깐 정차(도착)
          this.emit(v, out, { kind: 'arrival', node })
          v.offset = 0
          v.stopTicks = 5 + Math.floor(this.random() * 10)
          // 정차 동안은 다음 링크 출발 노드에 서 있다
          break
        }
        this.enter(v, out)
      }
      if (v.stopTicks > 0) continue
      cur = this.index.linkById.get(v.link)!
      this.emit(v, out, { kind: 'status', curNode: cur.from, nextNode: cur.to, remainMm: Math.round(cur.length - v.offset), speedMmS: v.speed, destNode: null })
    }
    return { type: 'delta', streamId: this.streamId, streamSeq: ++this.streamSeq, serverTime: this.now, events: out }
  }

  snapshot(): LiveSnapshot {
    const vehicles: LiveWireVehicle[] = []
    for (const v of this.vehicles) {
      if (v.seq === 0) continue
      const events = [...v.goCmds, ...(v.lastStatus ? [v.lastStatus] : []), ...(v.lastPos ? [v.lastPos] : []), ...(v.openWait ? [v.openWait] : [])]
      vehicles.push({ deviceId: v.id, seq: v.seq, lastEventTime: v.lastEventTime, events: events.map((e) => ({ ...e })) })
    }
    return { type: 'snapshot', streamId: this.streamId, streamSeq: this.streamSeq, serverTime: this.now, vehicles }
  }
}

/**
 * 가짜 전송. 서버 Delta를 받아 장애를 섞어 수신 모듈로 넘긴다.
 * Snapshot은 snapshotMode에 따라 바로(다음 마이크로태스크) · 수동(resolveSnapshots) · 실패로 응답한다.
 */
export class MockTransport implements LiveTransport {
  readonly server: MockLiveServer
  private handler: { message(m: LiveStreamMessage): void; closed(reason: string): void } | null = null
  /** 연결 수(재연결 확인용) */
  opens = 0
  snapshotRequests = 0
  snapshotMode: 'auto' | 'manual' | 'fail' = 'auto'
  /** 연결은 살아 있는 척하며 아무것도 보내지 않음(하트비트 끊김) */
  mute = false
  /** 이 순번의 Delta는 보내지 않음 */
  readonly dropDeltas = new Set<number>()
  /** 이 순번의 Delta는 두 번 보냄 */
  readonly duplicateDeltas = new Set<number>()
  /** 고른 이벤트를 다음 Delta로 미룸(차량별 순서 바뀜) */
  delayEvent: ((e: LiveWireEvent) => boolean) | null = null
  /** 고른 이벤트를 같은 Delta 안에서 한 번 더 보냄 */
  duplicateEvent: ((e: LiveWireEvent) => boolean) | null = null
  /** 고른 이벤트를 아예 보내지 않음(차량별 순번 누락) */
  dropEvent: ((e: LiveWireEvent) => boolean) | null = null
  /** Snapshot 응답을 이만큼 옛 상태로(서버가 Delta보다 늦은 상태를 줌 → 사이가 빔) */
  staleSnapshot: LiveSnapshot | null = null
  private carried: LiveWireEvent[] = []
  private pending: { resolve(s: LiveSnapshot): void; reject(e: Error): void; signal: AbortSignal; snap: LiveSnapshot }[] = []

  constructor(server: MockLiveServer) {
    this.server = server
  }

  get connected(): boolean {
    return this.handler !== null
  }

  open(handlers: { message(m: LiveStreamMessage): void; closed(reason: string): void }) {
    this.handler = handlers
    this.opens++
    return {
      close: () => {
        if (this.handler === handlers) this.handler = null
      },
    }
  }

  snapshot(signal: AbortSignal): Promise<LiveSnapshot> {
    this.snapshotRequests++
    const snap = this.staleSnapshot ?? this.server.snapshot()
    this.staleSnapshot = null
    if (this.snapshotMode === 'fail') return Promise.reject(new Error('snapshot failed'))
    if (this.snapshotMode === 'auto') return Promise.resolve(snap)
    return new Promise((resolve, reject) => this.pending.push({ resolve, reject, signal, snap }))
  }

  /** 수동 모드에서 기다리는 Snapshot에 응답(요청한 시점의 상태로) */
  resolveSnapshots() {
    const p = this.pending
    this.pending = []
    for (const x of p) if (!x.signal.aborted) x.resolve(x.snap)
  }

  /** 서버가 연결을 끊음(알림 있음) */
  disconnect(reason = 'server-closed') {
    const h = this.handler
    this.handler = null
    h?.closed(reason)
  }

  send(m: LiveStreamMessage) {
    if (!this.mute) this.handler?.message(m)
  }

  /** 서버 한 틱 → (장애를 섞어) 전달. 하트비트는 every틱마다 */
  tick(heartbeatEvery = 5): LiveDelta {
    const d = this.server.tick()
    // 지난 틱에 미룬 이벤트를 먼저, 이번 틱 이벤트 중 고른 것은 다음 틱으로
    let events = this.carried
    this.carried = []
    for (const e of d.events) (this.delayEvent?.(e) ? this.carried : events).push(e)
    if (this.dropEvent) events = events.filter((e) => !this.dropEvent!(e))
    if (this.duplicateEvent) events = events.flatMap((e) => (this.duplicateEvent!(e) ? [e, { ...e }] : [e]))
    const sent: LiveDelta = { ...d, events }
    if (this.handler && !this.dropDeltas.has(d.streamSeq)) {
      this.send(sent)
      if (this.duplicateDeltas.has(d.streamSeq)) this.send({ ...sent })
    }
    if (d.streamSeq % heartbeatEvery === 0) this.send({ type: 'heartbeat', streamId: d.streamId, streamSeq: d.streamSeq, serverTime: d.serverTime })
    return d
  }
}
