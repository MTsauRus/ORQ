// DSH-514 실시간 스트림 수신(position/liveFeed.ts) 검사 — 지어낸 맵 · 가짜 서버 · 가짜 시계. 실행: npm run test:map
// 기준: 같은 서버가 만든 모든 이벤트를 순서대로 직접 넣은 LiveTracker. 장애(중복 · 순서 바뀜 · 누락 · 끊김 · 늦은 Snapshot)를 섞어도
// 수신 모듈이 다시 맞춘 뒤의 위치가 기준과 같아야 하고, 맞추는 동안은 live가 아니어야 한다.
import assert from 'node:assert/strict'

import { LiveTracker } from '../src/map/position/live.ts'
import { wireEventToPosition, type LiveStreamMessage } from '../src/map/position/liveContract.ts'
import { LiveFeed, type LiveFeedConfig, type LiveTransport } from '../src/map/position/liveFeed.ts'
import { FakeClock, MockLiveServer, MockTransport, TICK_MS, flush, ringMap } from './live-mock.ts'

let passed = 0
async function check(name: string, fn: () => Promise<void> | void) {
  await fn()
  passed++
  console.log(`ok - ${name}`)
}

const FEED: Partial<LiveFeedConfig> = { heartbeatTimeoutMs: 3000, reconnectBaseMs: 1000, reconnectMaxMs: 8000, reorderWindowMs: 1000 }

function setup(count: number, opts: { seed?: number; feed?: Partial<LiveFeedConfig>; prehistory?: number } = {}) {
  const index = ringMap(Math.max(200, count * 4))
  const server = new MockLiveServer(index, count, opts.seed ?? 1)
  const transport = new MockTransport(server)
  const clock = new FakeClock()
  const feed = new LiveFeed(index, transport, { clock, feed: { ...FEED, ...opts.feed } })
  const h = {
    index,
    server,
    transport,
    clock,
    feed,
    /** 서버 n틱(0.2초씩) — 전송 장애는 transport 설정대로 */
    async step(n = 1) {
      for (let i = 0; i < n; i++) {
        transport.tick()
        clock.advance(TICK_MS)
        await flush()
      }
    },
    /** 서버가 만든 모든 이벤트를 순서대로 넣은 기준 계산기와 지금 위치를 비교 */
    assertMatchesReference() {
      const ref = new LiveTracker(index)
      for (const e of server.log) ref.ingest(wireEventToPosition(e))
      const t = server.now
      const norm = (ps: ReturnType<LiveTracker['positionsAt']>) => ps.sort((a, b) => (a.vehicleId < b.vehicleId ? -1 : 1))
      assert.deepEqual(norm(feed.positionsAt(t)), norm(ref.positionsAt(t)))
    },
  }
  return h
}

/** 연결 전에 서버가 먼저 돌던 시간(이력) */
async function started(count: number, opts: Parameters<typeof setup>[1] = {}) {
  const h = setup(count, opts)
  await h.step(opts.prehistory ?? 10)
  h.feed.start()
  await flush()
  return h
}

await check('20대: 처음 상태(Snapshot) 뒤 변경(Delta)을 이어 받아 기준과 같다', async () => {
  const h = await started(20)
  assert.equal(h.feed.state, 'live')
  assert.equal(h.feed.vehicleCount, 20)
  h.assertMatchesReference()
  await h.step(50)
  assert.equal(h.feed.state, 'live')
  h.assertMatchesReference()
  assert.equal(h.feed.stats.snapshots, 1)
  assert.equal(h.feed.stats.resyncs, 0)
  assert.equal(h.feed.stats.duplicateEvents, 0)
})

await check('100대: 정상 갱신 30초', async () => {
  const h = await started(100, { seed: 2 })
  await h.step(150)
  assert.equal(h.feed.state, 'live')
  h.assertMatchesReference()
  assert.equal(h.feed.stats.deltas, 150)
})

await check('Snapshot이 늦게 와도 그 사이 Delta를 쌓아 두었다가 이어 붙인다(누락 없음)', async () => {
  const h = setup(20)
  await h.step(10)
  h.transport.snapshotMode = 'manual'
  h.feed.start()
  assert.equal(h.feed.state, 'syncing')
  await h.step(5) // Delta 11 ~ 15가 쌓임. Snapshot은 요청 시점(순번 10) 상태
  assert.equal(h.feed.state, 'syncing')
  h.transport.resolveSnapshots()
  await flush()
  assert.equal(h.feed.state, 'live')
  h.assertMatchesReference()
  await h.step(10)
  h.assertMatchesReference()
})

await check('Snapshot이 쌓인 Delta보다 옛 상태면(사이가 빔) 이어 붙이지 않고 다시 받는다', async () => {
  const h = setup(20)
  await h.step(10)
  const old = h.server.snapshot() // 순번 10
  await h.step(3) // 11 ~ 13은 연결 전이라 못 받음
  h.transport.snapshotMode = 'manual'
  h.transport.staleSnapshot = old
  h.feed.start()
  await h.step(2) // 14, 15 쌓임
  h.transport.snapshotMode = 'auto'
  h.transport.resolveSnapshots() // 순번 10 상태 → 14 앞이 빔
  await flush()
  await flush()
  assert.equal(h.feed.stats.resyncReasons['snapshot-delta-gap'], 1)
  assert.equal(h.feed.state, 'live')
  h.assertMatchesReference()
})

await check('중복 전달(같은 Delta 두 번 · 같은 이벤트 두 번)은 한 번만 반영', async () => {
  const h = await started(20)
  h.transport.duplicateDeltas.add(h.server.streamSeq + 3)
  let n = 0
  h.transport.duplicateEvent = (e) => e.kind === 'status' && ++n % 10 === 0
  await h.step(20)
  assert.equal(h.feed.stats.duplicateDeltas, 1)
  assert.ok(h.feed.stats.duplicateEvents > 0)
  assert.equal(h.feed.stats.resyncs, 0)
  assert.equal(h.feed.state, 'live')
  h.assertMatchesReference()
})

await check('차량별 순서가 바뀌어 와도(늦은 이벤트) 기다렸다 순번대로 넣는다', async () => {
  const h = await started(20)
  // 노드 통과는 같은 틱의 상태 송신보다 순번이 앞이다 — 통과만 다음 틱으로 미루면 뒤 순번이 먼저 온다
  h.transport.delayEvent = (e) => e.deviceId === 'OHT-0003' && e.kind === 'through'
  let sawPending = false
  for (let i = 0; i < 5; i++) {
    await h.step(1)
    if (h.feed.vehicleStatus('OHT-0003')!.pending > 0) sawPending = true
  }
  assert.ok(sawPending)
  h.transport.delayEvent = null
  await h.step(2)
  assert.ok(h.feed.stats.reorderedEvents > 0)
  assert.equal(h.feed.stats.resyncs, 0)
  assert.equal(h.feed.vehicleStatus('OHT-0003')!.pending, 0)
  h.assertMatchesReference()
})

await check('차량별 순번 누락은 기다린 뒤 누락으로 보고 Snapshot부터 다시 맞춘다', async () => {
  const h = await started(20)
  let dropped = false
  h.transport.dropEvent = (e) => !dropped && e.deviceId === 'OHT-0005' && e.kind === 'status' && (dropped = true)
  await h.step(1)
  h.transport.dropEvent = null
  await h.step(2)
  assert.equal(h.feed.state, 'live') // 아직 기다리는 중(reorderWindowMs 1초)
  assert.ok(h.feed.vehicleStatus('OHT-0005')!.pending > 0)
  let sawResync = false
  const off = h.feed.onState((s) => {
    if (s === 'resyncing') sawResync = true
  })
  await h.step(6)
  off()
  assert.ok(sawResync)
  assert.equal(h.feed.stats.resyncReasons['event-gap'], 1)
  assert.equal(h.feed.state, 'live')
  h.assertMatchesReference()
})

await check('Delta 누락: 다음 Delta에서 빈틈을 보고 다시 맞춘다', async () => {
  const h = await started(20)
  h.transport.dropDeltas.add(h.server.streamSeq + 2)
  await h.step(4)
  assert.equal(h.feed.stats.resyncReasons['delta-gap'], 1)
  assert.equal(h.feed.state, 'live')
  h.assertMatchesReference()
})

await check('마지막 Delta 누락: 다음 Delta 전이라도 하트비트 순번으로 알아챈다', async () => {
  const h = await started(20, { prehistory: 10 }) // 하트비트는 5틱마다(순번 15에서)
  h.transport.dropDeltas.add(15)
  await h.step(5)
  assert.equal(h.feed.stats.resyncReasons['heartbeat-gap'], 1)
  assert.equal(h.feed.stats.resyncReasons['delta-gap'] ?? 0, 0)
  h.assertMatchesReference()
})

await check('서버가 연결을 끊으면 늘어나는 간격으로 다시 연결하고 Snapshot부터 맞춘다', async () => {
  const h = await started(20)
  h.transport.disconnect()
  assert.equal(h.feed.state, 'reconnecting')
  await h.step(4) // 0.8초 — 아직 재연결 전(1초), 그동안 이벤트는 못 받음
  assert.equal(h.transport.opens, 1)
  await h.step(2)
  assert.equal(h.transport.opens, 2)
  assert.equal(h.feed.state, 'live')
  assert.equal(h.feed.stats.disconnects, 1)
  assert.equal(h.feed.stats.reconnects, 1)
  h.assertMatchesReference()
})

await check('조용한 끊김(아무 메시지 없음)은 하트비트 시간 초과로 알아채고 다시 연결', async () => {
  const h = await started(20)
  h.transport.mute = true
  await h.step(14) // 2.8초
  assert.equal(h.feed.state, 'live')
  await h.step(2) // 3초 넘음
  assert.equal(h.feed.state, 'reconnecting')
  assert.equal(h.feed.stats.resyncReasons['disconnect:heartbeat-timeout'], 1)
  h.transport.mute = false
  await h.step(6)
  assert.equal(h.feed.state, 'live')
  h.assertMatchesReference()
})

await check('Snapshot이 계속 실패하면 몇 번 다시 받다가 연결부터 다시, 간격은 1 · 2 · 4초로 늘어난다', async () => {
  const h = setup(20)
  await h.step(5)
  h.transport.snapshotMode = 'fail'
  h.feed.start()
  await flush()
  await flush()
  await flush()
  await flush()
  assert.equal(h.feed.state, 'reconnecting')
  assert.equal(h.feed.stats.snapshotFailures, 4) // 처음 1 + 다시 3
  const opensAt: number[] = []
  for (let i = 0; i < 40; i++) {
    const before = h.transport.opens
    await h.step(1)
    for (let k = 0; k < 4; k++) await flush()
    if (h.transport.opens > before) opensAt.push(i)
  }
  // 재연결 시각(틱 0.2초 단위): 1초 뒤, 그 뒤 2초, 그 뒤 4초
  assert.deepEqual(opensAt.slice(0, 3).map((x, i, a) => (i === 0 ? x + 1 : x - a[i - 1])), [5, 10, 20])
  h.transport.snapshotMode = 'auto'
  await h.step(45)
  assert.equal(h.feed.state, 'live')
  h.assertMatchesReference()
})

await check('서버가 다시 맞추라고 하면(resync-required) Snapshot부터', async () => {
  const h = await started(20)
  h.transport.send({ type: 'resync-required', streamId: h.server.streamId, reason: 'buffer-overflow' })
  await flush()
  assert.equal(h.feed.stats.resyncReasons['server:buffer-overflow'], 1)
  assert.equal(h.feed.state, 'live')
  await h.step(3)
  h.assertMatchesReference()
})

await check('끊긴 지난 연결에서 늦게 온 메시지는 무시', async () => {
  const index = ringMap(200)
  const server = new MockLiveServer(index, 5)
  const clock = new FakeClock()
  const handlers: { message(m: LiveStreamMessage): void; closed(r: string): void }[] = []
  const transport: LiveTransport = {
    open(h) {
      handlers.push(h)
      return { close() {} }
    },
    snapshot: () => Promise.resolve(server.snapshot()),
  }
  const feed = new LiveFeed(index, transport, { clock, feed: FEED })
  server.tick()
  feed.start()
  await flush()
  handlers[0].closed('lost')
  clock.advance(1000)
  await flush()
  assert.equal(handlers.length, 2)
  assert.equal(feed.state, 'live')
  const d = server.tick()
  handlers[0].message(d) // 지난 연결
  assert.equal(feed.stats.staleMessages, 1)
  assert.equal(feed.stats.deltas, 0)
  handlers[1].message(d)
  assert.equal(feed.stats.deltas, 1)
})

await check('관측이 끊긴 차량만 오래된 차량 · 무수신이 되고, 다른 차량은 그대로', async () => {
  const h = await started(20, { feed: { staleMs: 3000 } })
  h.server.silence('OHT-0007')
  await h.step(20) // 4초
  const stale = h.feed.staleVehicles().map((s) => s.deviceId)
  assert.deepEqual(stale, ['OHT-0007'])
  assert.equal(h.feed.state, 'live')
  h.assertMatchesReference()
  await h.step(40) // 무수신 10초 넘음
  const p = h.feed.positionsAt(h.server.now).find((x) => x.vehicleId === 'OHT-0007')!
  assert.equal(p.state, 'offline')
  assert.ok(h.feed.positionsAt(h.server.now).filter((x) => x.vehicleId !== 'OHT-0007').every((x) => x.state !== 'offline'))
  h.server.silence('OHT-0007', false)
  await h.step(2)
  assert.deepEqual(h.feed.staleVehicles(), [])
  h.assertMatchesReference()
})

await check('맞추는 동안(Snapshot 대기)에는 live가 아니고, 계산기는 마지막으로 맞춘 상태를 유지', async () => {
  const h = await started(20)
  h.transport.snapshotMode = 'manual'
  h.transport.dropDeltas.add(h.server.streamSeq + 1)
  await h.step(2)
  assert.equal(h.feed.state, 'resyncing')
  assert.equal(h.feed.isLive, false)
  assert.equal(h.feed.positionsAt(h.server.now).length, 20)
  h.transport.snapshotMode = 'auto'
  h.transport.resolveSnapshots()
  await flush()
  assert.equal(h.feed.state, 'live')
  await h.step(1)
  h.assertMatchesReference()
})

await check('5,000대: Snapshot + 5초 갱신이 기준과 같다', async () => {
  const h = await started(5000, { prehistory: 3 })
  assert.equal(h.feed.vehicleCount, 5000)
  await h.step(25)
  assert.equal(h.feed.state, 'live')
  assert.equal(h.feed.positionsAt(h.server.now).length, 5000)
  h.assertMatchesReference()
})

await check('설정값 검사: 음수 · NaN은 거부', () => {
  const index = ringMap(200)
  const t = new MockTransport(new MockLiveServer(index, 1))
  assert.throws(() => new LiveFeed(index, t, { feed: { heartbeatTimeoutMs: -1 } }), RangeError)
  assert.throws(() => new LiveFeed(index, t, { feed: { reorderWindowMs: Number.NaN } }), RangeError)
})

console.log(`\n${passed}개 통과`)
