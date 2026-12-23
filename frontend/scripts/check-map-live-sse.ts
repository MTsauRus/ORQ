// DSH-514 SSE 전송(position/sseLiveTransport.ts) 검사 — 잠정 계약 v0.2 · Node 가짜 SSE 서버(실제 서버 API 아님) · 지어낸 맵 · 지어낸 차량.
// 실행: npm run test:map
// 1) SSE 해석기 · 응답 해석(codec) 단위 검사
// 2) 실제 HTTP 위에서 수신 모듈(LiveFeed, 수정 없음) + SSE 전송 + 가짜 SSE 서버 통합 검사.
//    기준은 수신 모듈 검사(check-map-live-feed.ts)와 같다: 장애를 섞어도 다시 맞춘 뒤의 위치가
//    서버가 만든 모든 이벤트를 순서대로 넣은 LiveTracker와 같아야 한다. 더해 동시 연결 수 · 남은 타이머 · 열린 소켓을 확인한다.
//    타이머(하트비트 끊김 · 재연결 대기 · 순서 대기)는 가짜 시계로 돌리고, 네트워크만 실제(127.0.0.1)로 주고받는다.
import assert from 'node:assert/strict'

import { LiveTracker } from '../src/map/position/live.ts'
import { wireEventToPosition, type LiveStreamMessage } from '../src/map/position/liveContract.ts'
import { LiveFeed, type LiveFeedConfig, type LiveTransport } from '../src/map/position/liveFeed.ts'
import { LiveContractError, v02Codec } from '../src/map/position/liveWireCodec.ts'
import { createSseParser, LiveHttpError, SseLiveTransport } from '../src/map/position/sseLiveTransport.ts'
import { FakeLiveSseServer, SNAPSHOT_PATH, STREAM_PATH } from './live-sse-fake-server.ts'
import { FakeClock, MockLiveServer, TICK_MS, ringMap } from './live-mock.ts'

let passed = 0
async function check(name: string, fn: () => Promise<void> | void) {
  await fn()
  passed++
  console.log(`ok - ${name}`)
}

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms))

async function waitFor(what: string, cond: () => boolean, ms = 3000) {
  const end = Date.now() + ms
  while (!cond()) {
    if (Date.now() > end) throw new Error(`기다림 시간 초과: ${what}`)
    await sleep(2)
  }
}

// ---------------------------------------------------------------- 1. 단위 검사

function parseAll(chunks: string[]) {
  const out: [string, string][] = []
  const p = createSseParser((e, d) => out.push([e, d]))
  for (const c of chunks) p.push(c)
  return out
}

await check('SSE 해석: 이벤트 이름 · 여러 줄 data · 주석 · 이름 없는 이벤트 · 끝나지 않은 이벤트는 내보내지 않음', () => {
  const text = '﻿: hello\nevent: delta\ndata: {"a":1}\n\n: heartbeat 주석\n\ndata: x\ndata: y\n\nevent: heartbeat\ndata\n\nevent: delta\ndata: 끝나지 않음\n'
  assert.deepEqual(parseAll([text]), [
    ['delta', '{"a":1}'],
    ['message', 'x\ny'],
    ['heartbeat', ''],
  ])
})

await check('SSE 해석: 한 글자씩 · CRLF · CR만 · 청크 끝 CR 다음 청크 LF여도 결과가 같다', () => {
  const lf = 'event: delta\ndata: 가나다\n\nevent: heartbeat\ndata: {"b":2}\n\n'
  const want = parseAll([lf])
  assert.equal(want.length, 2)
  assert.deepEqual(parseAll([...lf]), want)
  const crlf = lf.replaceAll('\n', '\r\n')
  assert.deepEqual(parseAll([crlf]), want)
  assert.deepEqual(parseAll([...crlf]), want)
  assert.deepEqual(parseAll([lf.replaceAll('\n', '\r')]), want)
  // CR이 청크 끝에 오고 LF가 다음 청크 처음에 와도 빈 줄로 두 번 세지 않는다
  const split = crlf.split('\r')
  assert.deepEqual(parseAll(split.map((s, i) => (i < split.length - 1 ? `${s}\r` : s))), want)
})

await check('SSE 해석: 콜론 뒤 공백 없음 · id · retry · 모르는 필드 무시, 이미 훑은 글자를 다시 훑지 않아도 결과 같음, 줄 · 이벤트 길이 상한', () => {
  assert.deepEqual(parseAll(['id: 7\nretry: 10\nfoo: bar\nevent:delta\ndata:x\n\n']), [['delta', 'x']])
  // 긴 줄이 여러 청크로 와도(줄바꿈 없이 이어짐) 한 번에 받은 것과 같다
  const big = 'event: delta\ndata: ' + 'a'.repeat(50_000) + '\n\n'
  const pieces: string[] = []
  for (let i = 0; i < big.length; i += 997) pieces.push(big.slice(i, i + 997))
  assert.deepEqual(parseAll(pieces), parseAll([big]))
  const small = (chunks: string[]) => {
    const p = createSseParser(() => {}, 100)
    for (const c of chunks) p.push(c)
  }
  assert.throws(() => small(['data: ' + 'x'.repeat(200)]), LiveContractError)
  assert.throws(() => small([('data: ' + 'x'.repeat(40) + '\n').repeat(4)]), LiveContractError)
  small([('data: ' + 'x'.repeat(40) + '\n\n').repeat(10)])
})

await check('응답 해석(v0.2): 가짜 서버의 Snapshot · Delta · 하트비트가 그대로 돌아온다, 모르는 SSE 이벤트는 무시', () => {
  const server = new MockLiveServer(ringMap(200), 10, 3)
  for (let i = 0; i < 20; i++) server.tick()
  const snap = server.snapshot()
  assert.deepEqual(v02Codec.decodeSnapshot(JSON.stringify(snap)), snap)
  const d = server.tick()
  assert.deepEqual(v02Codec.decodeStream('delta', JSON.stringify(d)), d)
  const hb = { type: 'heartbeat', streamId: d.streamId, streamSeq: d.streamSeq, serverTime: d.serverTime } as const
  assert.deepEqual(v02Codec.decodeStream('heartbeat', JSON.stringify(hb)), hb)
  assert.deepEqual(v02Codec.decodeStream('resync-required', JSON.stringify({ type: 'resync-required', streamId: 's', reason: 'r' })), { type: 'resync-required', streamId: 's', reason: 'r' })
  assert.equal(v02Codec.decodeStream('ready', '{}'), null)
  assert.equal(v02Codec.decodeStream('message', 'not json'), null)
})

await check('응답 해석(v0.2): 계약과 다르면 LiveContractError(JSON 아님 · seq 0 · 상태 송신 노드 없음 · 같은 차량 두 번 · 차량 seq보다 큰 이벤트)', () => {
  const ev = { eventId: 'e', deviceId: 'OHT-0001', seq: 1, eventTime: 1, source: 'SIDEA', kind: 'status', curNode: 1, nextNode: 2, remainMm: 10, speedMmS: 100, destNode: null }
  const delta = (events: unknown[]) => JSON.stringify({ type: 'delta', streamId: 's', streamSeq: 1, serverTime: 1, events })
  assert.throws(() => v02Codec.decodeStream('delta', '{'), LiveContractError)
  assert.throws(() => v02Codec.decodeStream('delta', delta([{ ...ev, seq: 0 }])), LiveContractError)
  assert.throws(() => v02Codec.decodeStream('delta', delta([{ ...ev, curNode: null }])), LiveContractError)
  assert.throws(() => v02Codec.decodeStream('heartbeat', JSON.stringify({ type: 'heartbeat', streamId: 's', streamSeq: -1, serverTime: 1 })), LiveContractError)
  assert.throws(() => v02Codec.decodeStream('delta', JSON.stringify({ type: 'heartbeat', streamId: 's', streamSeq: 1, serverTime: 1 })), LiveContractError)
  // 모르는 종류는 계산기가 '수신'으로 받으므로 통과
  assert.equal(v02Codec.decodeStream('delta', delta([{ ...ev, kind: 'pause' }]))?.type, 'delta')
  const veh = { deviceId: 'OHT-0001', seq: 1, lastEventTime: 1, events: [ev] }
  const snap = (vehicles: unknown[]) => JSON.stringify({ type: 'snapshot', streamId: 's', streamSeq: 0, serverTime: 1, vehicles })
  assert.equal(v02Codec.decodeSnapshot(snap([veh, { ...veh, deviceId: 'OHT-0002', events: [] }])).vehicles.length, 2)
  assert.throws(() => v02Codec.decodeSnapshot(snap([veh, veh])), LiveContractError)
  assert.throws(() => v02Codec.decodeSnapshot(snap([{ ...veh, seq: 0 }])), LiveContractError)
})

// ---------------------------------------------------------------- 2. 실제 HTTP 통합 검사

/** 타이머가 몇 개 남았는지 세는 가짜 시계(누수 확인) */
class CountingClock extends FakeClock {
  readonly active = new Set<unknown>()
  setTimeout(fn: () => void, ms: number): unknown {
    const h: unknown = super.setTimeout(() => {
      this.active.delete(h)
      fn()
    }, ms)
    this.active.add(h)
    return h
  }
  clearTimeout(h: unknown): void {
    this.active.delete(h)
    super.clearTimeout(h)
  }
}

/** 전송을 감싸 받은 메시지 · 끊김 이유를 기록(동작은 그대로 넘김) */
class Probe implements LiveTransport {
  readonly inner: SseLiveTransport
  opens = 0
  received = 0
  readonly types: LiveStreamMessage['type'][] = []
  readonly closedReasons: string[] = []
  constructor(inner: SseLiveTransport) {
    this.inner = inner
  }
  open(h: { message(m: LiveStreamMessage): void; closed(reason: string): void }) {
    this.opens++
    return this.inner.open({
      message: (m) => {
        this.received++
        this.types.push(m.type)
        h.message(m)
      },
      closed: (r) => {
        this.closedReasons.push(r)
        h.closed(r)
      },
    })
  }
  snapshot(signal: AbortSignal) {
    return this.inner.snapshot(signal)
  }
  get snapshotInStream() {
    return this.inner.snapshotInStream
  }
}

const FEED: Partial<LiveFeedConfig> = { heartbeatTimeoutMs: 3000, reconnectBaseMs: 1000, reconnectMaxMs: 8000, reorderWindowMs: 1000 }
const servers: FakeLiveSseServer[] = []

async function setup(count: number, opts: { seed?: number; prehistory?: number; start?: boolean; inline?: boolean } = {}) {
  const index = ringMap(Math.max(200, count * 4))
  const server = new FakeLiveSseServer(index, count, opts.seed ?? 1)
  servers.push(server)
  const base = await server.listen()
  for (let i = 0; i < (opts.prehistory ?? 10); i++) server.tick()
  const transport = new SseLiveTransport({ baseUrl: base, snapshotInStream: opts.inline ?? false })
  const probe = new Probe(transport)
  const clock = new CountingClock(server.live.now)
  const feed = new LiveFeed(index, probe, { clock, feed: FEED })
  const h = {
    index,
    server,
    transport,
    probe,
    clock,
    feed,
    /** 보낸 것이 다 도착하고 잠잠해질 때까지(실제 네트워크) */
    async settle(quietMs = 12) {
      const end = Date.now() + 5000
      let last = -1
      let since = Date.now()
      for (;;) {
        if (Date.now() > end) throw new Error('settle 시간 초과')
        await sleep(2)
        const sig = h.probe.received * 1000 + h.server.snapshotRequests * 7 + h.feed.stats.snapshots + h.feed.stats.snapshotFailures * 13 + h.server.streamOpens * 31
        if (sig !== last) {
          last = sig
          since = Date.now()
          continue
        }
        if (h.server.unflushed === 0 && Date.now() - since >= quietMs) return
      }
    },
    /** 서버 n틱 — 틱마다 도착을 기다리고 가짜 시계를 0.2초 흘린다 */
    async step(n = 1) {
      for (let i = 0; i < n; i++) {
        server.tick()
        await h.settle()
        clock.advance(TICK_MS)
      }
      await h.settle()
    },
    /** 가짜 시계만 흘림(재연결 대기 · 하트비트 끊김) */
    async advance(ms: number) {
      clock.advance(ms)
      await h.settle()
    },
    assertMatchesReference() {
      const ref = new LiveTracker(index)
      for (const e of server.live.log) ref.ingest(wireEventToPosition(e))
      const t = server.live.now
      const norm = (ps: ReturnType<LiveTracker['positionsAt']>) => ps.sort((a, b) => (a.vehicleId < b.vehicleId ? -1 : 1))
      assert.deepEqual(norm(feed.positionsAt(t)), norm(ref.positionsAt(t)))
    },
    async live() {
      await waitFor('live', () => feed.state === 'live')
      await h.settle()
    },
    async cleanup() {
      feed.stop()
      await waitFor('서버 연결 0', () => server.clients.size === 0)
      assert.equal(transport.streaming, false, '전송에 열린 스트림이 남음')
      assert.equal(clock.active.size, 0, `남은 타이머 ${clock.active.size}개`)
      assert.ok(server.maxConcurrent <= 1, `동시 연결 ${server.maxConcurrent}개`)
      await server.close()
    },
  }
  if (opts.start !== false) {
    feed.start()
    await h.live()
  }
  return h
}

await check('정상 연결: 스트림을 먼저 열고(응답 헤더 뒤) Snapshot을 받아 Delta를 이어 붙인다 — 20대 · 50틱, 기준과 같다', async () => {
  const h = await setup(20)
  assert.equal(h.feed.vehicleCount, 20)
  h.assertMatchesReference()
  await h.step(50)
  assert.equal(h.feed.state, 'live')
  h.assertMatchesReference()
  assert.deepEqual(h.server.requests.slice(0, 2), [STREAM_PATH, SNAPSHOT_PATH])
  assert.equal(h.server.streamOpens, 1)
  assert.equal(h.server.snapshotRequests, 1)
  assert.equal(h.feed.stats.snapshots, 1)
  assert.equal(h.feed.stats.deltas, 50)
  assert.equal(h.feed.stats.resyncs, 0)
  assert.equal(h.feed.stats.duplicateEvents, 0)
  await h.cleanup()
})

await check('Snapshot 조회 중 Delta: Snapshot 응답을 늦춘 동안 온 Delta 5개를 쌓았다가 Snapshot 뒤 순번부터 이어 붙인다(재동기화 없음)', async () => {
  const h = await setup(20, { start: false })
  h.server.snapshotMode = 'hold'
  h.feed.start()
  await waitFor('Snapshot 요청', () => h.server.heldSnapshots === 1)
  await h.step(5)
  assert.equal(h.feed.state, 'syncing')
  assert.ok(h.probe.types.filter((t) => t === 'delta').length >= 5)
  h.server.snapshotMode = 'auto'
  h.server.release()
  await h.live()
  assert.equal(h.feed.stats.deltas, 5)
  assert.equal(h.feed.stats.resyncs, 0)
  h.assertMatchesReference()
  await h.step(10)
  h.assertMatchesReference()
  await h.cleanup()
})

await check('하트비트: 연결 직후 · 5틱마다 받아 연결 유지, 하트비트가 알린 순번의 Delta가 빠지면 heartbeat-gap으로 다시 맞춘다', async () => {
  const h = await setup(10)
  await h.step(10)
  assert.ok(h.probe.types.filter((t) => t === 'heartbeat').length >= 3)
  const next = h.server.live.streamSeq + 5 - (h.server.live.streamSeq % 5)
  h.server.faults.dropDeltas.add(next)
  await h.step(next - h.server.live.streamSeq)
  await h.live()
  assert.equal(h.feed.stats.resyncReasons['heartbeat-gap'], 1)
  await h.step(5)
  h.assertMatchesReference()
  await h.cleanup()
})

await check('연결 종료(서버가 정상으로 닫음): closed(eof) → 수신 모듈이 1초 뒤 다시 연결 · Snapshot부터, 중복 연결 없음', async () => {
  const h = await setup(10)
  await h.step(5)
  h.server.endConnections()
  await waitFor('reconnecting', () => h.feed.state === 'reconnecting')
  assert.deepEqual(h.probe.closedReasons, ['eof'])
  await h.step(3) // 끊긴 동안 서버는 계속 돈다(0.6초 — 아직 다시 연결 전)
  assert.equal(h.server.streamOpens, 1)
  await h.advance(1000)
  await h.live()
  assert.equal(h.server.streamOpens, 2)
  assert.equal(h.feed.stats.snapshots, 2)
  assert.equal(h.feed.stats.resyncReasons['disconnect:eof'], 1)
  h.assertMatchesReference()
  await h.step(5)
  h.assertMatchesReference()
  await h.cleanup()
})

await check('네트워크 오류(소켓이 갑자기 끊김): closed(network) → 다시 연결 · Snapshot, 기준과 같다', async () => {
  const h = await setup(10)
  await h.step(5)
  h.server.dropConnections()
  await waitFor('reconnecting', () => h.feed.state === 'reconnecting')
  assert.deepEqual(h.probe.closedReasons, ['network'])
  await h.step(2)
  await h.advance(1000)
  await h.live()
  h.assertMatchesReference()
  await h.cleanup()
})

await check('재연결: 스트림 503이 이어지면 대기 1 → 2 → 4초로 늘리고 그동안 Snapshot은 요청하지 않는다, 서버가 돌아오면 정상', async () => {
  const h = await setup(10)
  h.server.streamStatus = 503
  h.server.dropConnections()
  await waitFor('reconnecting', () => h.feed.state === 'reconnecting')
  const snaps = h.server.snapshotRequests
  await h.advance(1000) // 2번째 연결 → 503
  await waitFor('2번째 시도', () => h.server.streamOpens === 2 && h.feed.state === 'reconnecting')
  await h.advance(1999)
  assert.equal(h.server.streamOpens, 2, '대기 2초 전에 다시 연결함')
  await h.advance(1) // 3번째 → 503
  await waitFor('3번째 시도', () => h.server.streamOpens === 3 && h.feed.state === 'reconnecting')
  assert.equal(h.server.snapshotRequests, snaps, '스트림이 열리지 않았는데 Snapshot을 요청함')
  assert.deepEqual(h.probe.closedReasons, ['network', 'http-503', 'http-503'])
  h.server.streamStatus = 200
  await h.advance(4000)
  await h.live()
  assert.equal(h.server.streamOpens, 4)
  h.assertMatchesReference()
  await h.cleanup()
})

await check('Snapshot 503: 바로 3번 더 요청해 모두 실패하면 연결을 끊고 다시 연결, 서버가 준비되면 정상', async () => {
  const h = await setup(10, { start: false })
  h.server.snapshotMode = 'error'
  h.feed.start()
  await waitFor('Snapshot 4번 실패 뒤 재연결 대기', () => h.feed.state === 'reconnecting')
  assert.equal(h.server.snapshotRequests, 4)
  assert.equal(h.feed.stats.snapshotFailures, 4)
  assert.equal(h.feed.stats.resyncReasons['disconnect:snapshot-retries'], 1)
  await waitFor('서버 연결 0', () => h.server.clients.size === 0)
  h.server.snapshotMode = 'auto'
  await h.advance(1000)
  await h.live()
  h.assertMatchesReference()
  await h.cleanup()
})

await check('중복: 같은 Delta 두 번 · 같은 이벤트 두 번을 버리고 재동기화하지 않는다', async () => {
  const h = await setup(20)
  h.server.faults.duplicateDeltas.add(h.server.live.streamSeq + 2)
  h.server.faults.duplicateEvent = (e) => e.deviceId === 'OHT-0003' && e.seq % 4 === 0
  await h.step(20)
  assert.equal(h.feed.stats.duplicateDeltas, 1)
  assert.ok(h.feed.stats.duplicateEvents > 0)
  assert.equal(h.feed.stats.resyncs, 0)
  h.assertMatchesReference()
  await h.cleanup()
})

await check('누락: Delta 하나(delta-gap) · 차량 이벤트 하나(event-gap, 1초 대기 뒤)가 빠지면 Snapshot부터 다시 맞춘다', async () => {
  const h = await setup(20)
  h.server.faults.dropDeltas.add(h.server.live.streamSeq + 2) // 5의 배수가 아니도록 아래에서 고른다
  if ((h.server.live.streamSeq + 2) % 5 === 0) {
    h.server.faults.dropDeltas.clear()
    h.server.faults.dropDeltas.add(h.server.live.streamSeq + 3)
  }
  await h.step(6)
  await h.live()
  assert.equal(h.feed.stats.resyncReasons['delta-gap'], 1)
  h.assertMatchesReference()
  let dropped = false
  h.server.faults.dropEvent = (e) => !dropped && e.deviceId === 'OHT-0007' && (dropped = true)
  await h.step(8)
  await h.live()
  assert.equal(h.feed.stats.resyncReasons['event-gap'], 1)
  await h.step(3)
  h.assertMatchesReference()
  await h.cleanup()
})

await check('순서 바뀜: 차량 이벤트가 다음 Delta로 밀려 와도 순번대로 다시 넣고 재동기화하지 않는다', async () => {
  const h = await setup(20)
  h.server.faults.delayEvent = (e) => e.deviceId === 'OHT-0005' && e.seq % 3 === 0
  await h.step(20)
  h.server.faults.delayEvent = null
  await h.step(2)
  assert.ok(h.feed.stats.reorderedEvents > 0)
  assert.equal(h.feed.stats.resyncs, 0)
  h.assertMatchesReference()
  await h.cleanup()
})

await check('서버 재시작: 연결이 끊기고 streamId가 바뀌면 다시 연결해 새 stream의 Snapshot으로 처음부터 맞춘다', async () => {
  const h = await setup(15)
  await h.step(5)
  const before = h.server.live.streamId
  h.server.restart()
  await waitFor('reconnecting', () => h.feed.state === 'reconnecting')
  await h.step(5)
  await h.advance(1000)
  await h.live()
  assert.notEqual(h.server.live.streamId, before)
  h.assertMatchesReference()
  await h.step(10)
  assert.equal(h.feed.state, 'live')
  h.assertMatchesReference()
  await h.cleanup()
})

await check('재동기화 요청(resync-required): 연결은 그대로 두고 Snapshot만 다시 받는다', async () => {
  const h = await setup(10)
  await h.step(3)
  h.server.sendResyncRequired('fake-test')
  await h.live()
  assert.equal(h.feed.stats.resyncReasons['server:fake-test'], 1)
  assert.equal(h.server.streamOpens, 1)
  assert.equal(h.server.snapshotRequests, 2)
  await h.step(5)
  h.assertMatchesReference()
  await h.cleanup()
})

await check('하트비트 끊김(연결은 살아 있으나 아무것도 안 옴): 3초 뒤 수신 모듈이 연결을 닫고(서버에서도 닫힘) 다시 연결', async () => {
  const h = await setup(10)
  h.server.faults.mute = true
  await h.step(3)
  await h.advance(3000)
  await waitFor('reconnecting', () => h.feed.state === 'reconnecting')
  await waitFor('서버 쪽 옛 연결 닫힘', () => h.server.clients.size === 0)
  assert.equal(h.feed.stats.resyncReasons['disconnect:heartbeat-timeout'], 1)
  assert.deepEqual(h.probe.closedReasons, [], '수신 모듈이 직접 닫은 연결에 closed를 알림')
  h.server.faults.mute = false
  await h.advance(1000)
  await h.live()
  h.assertMatchesReference()
  await h.cleanup()
})

await check('계약과 다른 Delta: closed(contract)로 연결을 닫고 다시 연결해 맞춘다', async () => {
  const h = await setup(10)
  h.server.corruptNextDelta = true
  await h.step(1)
  await waitFor('reconnecting', () => h.feed.state === 'reconnecting')
  assert.deepEqual(h.probe.closedReasons, ['contract'])
  await h.advance(1000)
  await h.live()
  h.assertMatchesReference()
  await h.cleanup()
})

await check('구독 해제 · 정리: stop() 뒤 서버 연결 0 · 남은 타이머 0 · 그 뒤 서버 메시지는 받지 않음, 응답 전 Snapshot은 취소', async () => {
  const h = await setup(10, { start: false })
  h.server.snapshotMode = 'hold'
  h.feed.start()
  await waitFor('Snapshot 보류', () => h.server.heldSnapshots === 1)
  h.feed.stop()
  await waitFor('서버 연결 0', () => h.server.clients.size === 0)
  const received = h.probe.received
  h.server.tick()
  h.server.release()
  await sleep(30)
  assert.equal(h.probe.received, received)
  assert.equal(h.feed.state, 'stopped')
  assert.equal(h.feed.stats.snapshots, 0)
  await h.cleanup()
})

await check('Snapshot은 스트림 응답 헤더를 받은 뒤에만 요청: 서버가 헤더를 늦추는 동안 Snapshot 요청 0, 헤더가 오면 요청하고 정상', async () => {
  const h = await setup(10, { start: false })
  h.server.holdStreamHeaders = true
  h.feed.start()
  await waitFor('스트림 요청 도착', () => h.server.heldStreamCount === 1)
  await sleep(50)
  assert.equal(h.server.snapshotRequests, 0)
  assert.equal(h.feed.state, 'syncing')
  h.server.holdStreamHeaders = false
  h.server.releaseStreams()
  await h.live()
  assert.equal(h.server.snapshotRequests, 1)
  h.assertMatchesReference()
  await h.cleanup()
})

// ---------------------------------------------------------------- DSH-530 Snapshot을 스트림 첫 메시지로

await check('DSH-530 Snapshot 먼저: 스트림 하나만 열고(따로 Snapshot 요청 0) 첫 메시지 Snapshot에 Delta를 이어 붙인다 — 20대 · 50틱, 기준과 같다', async () => {
  const h = await setup(20, { inline: true })
  assert.equal(h.feed.vehicleCount, 20)
  h.assertMatchesReference()
  await h.step(50)
  assert.equal(h.feed.state, 'live')
  h.assertMatchesReference()
  assert.deepEqual(h.server.requests, [STREAM_PATH])
  assert.equal(h.server.snapshotRequests, 0)
  assert.equal(h.server.inlineSnapshots, 1)
  assert.equal(h.feed.stats.snapshots, 1)
  assert.equal(h.feed.stats.deltas, 50)
  assert.equal(h.feed.stats.resyncs, 0)
  assert.ok(!h.probe.types.includes('snapshot' as never), 'Snapshot을 스트림 메시지로 넘기지 않는다')
  await h.cleanup()
})

await check('DSH-530 Snapshot 먼저: 누락(delta-gap)이면 연결을 둔 채 Snapshot만 받지 않고 스트림째 다시 연결해 맞춘다, 기준과 같다', async () => {
  const h = await setup(20, { inline: true })
  const skip = (h.server.live.streamSeq + 2) % 5 === 0 ? 3 : 2 // 하트비트(5틱마다)가 먼저 알리지 않도록
  h.server.faults.dropDeltas.add(h.server.live.streamSeq + skip)
  await h.step(skip + 1)
  await h.advance(1000)
  await h.live()
  await h.step(5)
  assert.equal(h.feed.state, 'live')
  h.assertMatchesReference()
  assert.equal(h.server.snapshotRequests, 0)
  assert.equal(h.server.streamOpens, 2)
  assert.equal(h.server.inlineSnapshots, 2)
  assert.equal(h.feed.stats.resyncReasons['disconnect:delta-gap'], 1)
  await h.cleanup()
})

await check('DSH-530 Snapshot 먼저: 옛 서버(첫 메시지가 하트비트)면 Snapshot을 따로 요청해 맞춘다', async () => {
  const h = await setup(20, { inline: true, start: false })
  h.server.inlineSupported = false
  h.feed.start()
  await h.live()
  await h.step(10)
  h.assertMatchesReference()
  assert.equal(h.server.inlineSnapshots, 0)
  assert.equal(h.server.snapshotRequests, 1)
  await h.cleanup()
})

await check('DSH-530 Snapshot 먼저: 맞추자마자 다시 맞추기가 반복돼도 재연결 간격이 1 → 2 → 4초로 늘어난다(30초 이어져야 처음으로)', async () => {
  const h = await setup(20, { inline: true })
  for (const wait of [1000, 2000, 4000]) {
    const opens = h.server.streamOpens
    h.server.sendResyncRequired('test')
    await h.settle()
    await h.advance(wait - 1)
    assert.equal(h.server.streamOpens, opens, `${wait}ms 전에 다시 연결함`)
    await h.advance(1)
    await h.live()
    assert.equal(h.server.streamOpens, opens + 1)
  }
  h.assertMatchesReference()
  assert.equal(h.server.snapshotRequests, 0)
  await h.cleanup()
})

await check('전송 단독: 스트림을 기다리던 Snapshot을 취소하면 AbortError로 끝나고 서버에 요청하지 않는다 · SSE가 아닌 응답은 closed(not-event-stream)', async () => {
  const server = new FakeLiveSseServer(ringMap(200), 5)
  servers.push(server)
  const base = await server.listen()
  server.holdStreamHeaders = true
  const t = new SseLiveTransport({ baseUrl: base })
  const reasons: string[] = []
  const c = t.open({ message: () => {}, closed: (r) => reasons.push(r) })
  await waitFor('스트림 요청 도착', () => server.heldStreamCount === 1)
  const ac = new AbortController()
  const pending = t.snapshot(ac.signal)
  ac.abort()
  await assert.rejects(pending, (e: unknown) => e instanceof Error && e.name === 'AbortError')
  assert.equal(server.snapshotRequests, 0)
  c.close()
  assert.deepEqual(reasons, [])
  server.holdStreamHeaders = false
  server.streamContentType = 'text/plain'
  const r2: string[] = []
  t.open({ message: () => {}, closed: (r) => r2.push(r) })
  await waitFor('not-event-stream', () => r2.length === 1)
  assert.deepEqual(r2, ['not-event-stream'])
  await server.close()
})

/** 바이트 조각을 그대로 흘려보내는 가짜 fetch(UTF-8 글자가 청크 사이에서 잘리는 경우) */
function byteFetch(chunks: Uint8Array[]): typeof fetch {
  return async () =>
    new Response(
      new ReadableStream<Uint8Array>({
        start(ctrl) {
          for (const c of chunks) ctrl.enqueue(c)
          ctrl.close()
        },
      }),
      { status: 200, headers: { 'Content-Type': 'text/event-stream; charset=utf-8' } },
    )
}

await check('전송 단독: UTF-8 글자가 바이트 청크 사이에서 잘려도 같은 메시지, 모르는 이벤트 이름은 세고 버림, 받는 쪽 예외는 closed(handler-error)', async () => {
  const msg = { type: 'resync-required', streamId: '스트림-가', reason: '이유-나다' }
  const bytes = new TextEncoder().encode(`event: ready\ndata: {}\n\nevent: resync-required\ndata: ${JSON.stringify(msg)}\n\n`)
  const cut = bytes.indexOf(0xea) + 1 // 한글 첫 글자 첫 바이트 뒤에서 자름
  const got: LiveStreamMessage[] = []
  const reasons: string[] = []
  const t = new SseLiveTransport({ fetch: byteFetch([bytes.slice(0, cut), bytes.slice(cut)]) })
  t.open({ message: (m) => got.push(m), closed: (r) => reasons.push(r) })
  await waitFor('eof', () => reasons.length === 1)
  assert.deepEqual(got, [msg])
  assert.equal(t.ignoredEvents, 1)
  assert.deepEqual(reasons, ['eof'])
  // 받는 쪽이 예외를 던지면 네트워크 오류로 숨기지 않는다
  const errors: unknown[] = []
  const orig = console.error
  console.error = (...a: unknown[]) => errors.push(a)
  try {
    const t2 = new SseLiveTransport({ fetch: byteFetch([bytes]) })
    const r2: string[] = []
    t2.open({
      message: () => {
        throw new Error('handler bug')
      },
      closed: (r) => r2.push(r),
    })
    await waitFor('handler-error', () => r2.length === 1)
    assert.deepEqual(r2, ['handler-error'])
    assert.equal(errors.length, 1)
  } finally {
    console.error = orig
  }
})

await check('전송 단독: close() 뒤에는 closed를 알리지 않고, 열린 스트림이 없으면 Snapshot을 바로 요청 · HTTP 오류는 LiveHttpError', async () => {
  const server = new FakeLiveSseServer(ringMap(200), 5)
  servers.push(server)
  const base = await server.listen()
  const t = new SseLiveTransport({ baseUrl: base })
  const reasons: string[] = []
  const c = t.open({ message: () => {}, closed: (r) => reasons.push(r) })
  await waitFor('연결', () => server.clients.size === 1)
  c.close()
  c.close()
  await waitFor('서버 연결 0', () => server.clients.size === 0)
  await sleep(20)
  assert.deepEqual(reasons, [])
  assert.equal(t.streaming, false)
  const snap = await t.snapshot(new AbortController().signal)
  assert.equal(snap.streamId, server.live.streamId)
  server.snapshotMode = 'error'
  await assert.rejects(t.snapshot(new AbortController().signal), (e: unknown) => e instanceof LiveHttpError && e.status === 503 && e.code === 'LIVE_WARMING_UP')
  // 경로가 다르면(서버에 그 API가 없음) 404로 끝난다
  const missing = new SseLiveTransport({ baseUrl: base, streamPath: '/api/v1/live/nope' })
  const r2: string[] = []
  missing.open({ message: () => {}, closed: (r) => r2.push(r) })
  await waitFor('404', () => r2.length === 1)
  assert.deepEqual(r2, ['http-404'])
  await server.close()
})

for (const s of servers) await s.close()
// 열린 소켓 · 서버가 남지 않았는지(누수 확인)
await sleep(20)
const left = process.getActiveResourcesInfo().filter((r) => r === 'TCPSocketWrap' || r === 'TCPServerWrap')
assert.deepEqual(left, [], `남은 네트워크 자원: ${left.join(', ')}`)

console.log(`\n${passed}개 통과`)
