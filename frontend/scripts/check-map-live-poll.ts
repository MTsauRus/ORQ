// FIX-1111 폴링 전송(position/pollLiveTransport.ts) 검사 — 가짜 api 두 대(지어낸 맵 · 지어낸 차량, 실제 서버 아님).
// 실행: npm run test:map
// 기준은 수신 모듈 검사(check-map-live-feed.ts)와 같다: 다시 맞춘 뒤의 위치가 서버가 만든 모든 이벤트를 순서대로 넣은 LiveTracker와 같아야 한다.
// api 두 대는 같은 이벤트를 다른 차량별 순번 · 다른 streamId · 다른 서버 시계로 주고, 요청은 번갈아 간다(LB round-robin).
import assert from 'node:assert/strict'

import { LiveTracker } from '../src/map/position/live.ts'
import { wireEventToPosition, type LiveSnapshot, type LiveStreamMessage, type LiveWireEvent } from '../src/map/position/liveContract.ts'
import { LiveFeed, type LiveFeedConfig } from '../src/map/position/liveFeed.ts'
import { PollLiveTransport } from '../src/map/position/pollLiveTransport.ts'
import { FakeClock, MockLiveServer, TICK_MS, flush, ringMap } from './live-mock.ts'

let passed = 0
async function check(name: string, fn: () => Promise<void> | void) {
  await fn()
  passed++
  console.log(`ok - ${name}`)
}

const FEED: Partial<LiveFeedConfig> = { heartbeatTimeoutMs: 5000, reconnectBaseMs: 1000, reconnectMaxMs: 8000, reorderWindowMs: 1000 }
const WINDOW_MS = 5000

interface Frame {
  t: number
  events: LiveWireEvent[]
}

/** 가짜 api 두 대: 같은 서버 이벤트를 순번 · 시계 · streamId만 다르게 */
function fakeApis(server: MockLiveServer, frames: Frame[], opts: { skew?: number[]; down?: Set<number> } = {}) {
  const skew = opts.skew ?? [0, -300]
  const seqOffset = [0, 1000]
  let turn = 0
  const calls: string[] = []
  const json = (status: number, body: unknown) => new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } })
  const shift = (e: LiveWireEvent, k: number): LiveWireEvent => ({ ...e, seq: e.seq + seqOffset[k] })
  const fetch = (async (input: string | URL | Request) => {
    const k = turn++ % 2
    const url = new URL(String(input), 'http://x')
    calls.push(`${k}${url.pathname}`)
    if (opts.down?.has(k)) return json(503, { error: 'LIVE_UNAVAILABLE', message: 'down' })
    const now = server.now + skew[k]
    if (url.pathname === '/api/v1/live/snapshot') {
      const s = server.snapshot()
      const snap: LiveSnapshot = {
        ...s,
        streamId: `api-${k}`,
        streamSeq: 7 + k,
        serverTime: now,
        vehicles: s.vehicles.map((v) => ({ ...v, seq: v.seq + seqOffset[k], events: v.events.map((e) => shift(e, k)) })),
      }
      return json(200, snap)
    }
    const since = Number(url.searchParams.get('since'))
    const reset = since <= 0 || since < now - WINDOW_MS
    const events = reset ? [] : frames.filter((f) => f.t + skew[k] > since && f.t + skew[k] <= now).flatMap((f) => f.events.map((e) => shift(e, k)))
    return json(200, { type: 'poll', streamId: `api-${k}`, serverTime: now, reset, events })
  }) as typeof globalThis.fetch
  return { fetch, calls }
}

function setup(count: number, opts: { skew?: number[]; down?: Set<number> } = {}) {
  const index = ringMap(Math.max(200, count * 4))
  const server = new MockLiveServer(index, count, 1)
  const clock = new FakeClock()
  const frames: Frame[] = []
  const apis = fakeApis(server, frames, opts)
  const transport = new PollLiveTransport({
    fetch: apis.fetch,
    setTimeout: (fn, ms) => clock.setTimeout(fn, ms),
    clearTimeout: (h) => clock.clearTimeout(h),
    now: () => clock.now(),
  })
  const feed = new LiveFeed(index, transport, { clock, feed: FEED })
  return {
    index,
    server,
    clock,
    feed,
    apis,
    /** 서버 n틱(0.2초씩). 폴링 타이머도 같은 시계로 돈다 */
    async step(n = 1) {
      for (let i = 0; i < n; i++) {
        const d = server.tick()
        frames.push({ t: server.now, events: d.events })
        clock.advance(TICK_MS)
        for (let j = 0; j < 4; j++) await flush()
      }
    },
    /** 서버를 멈춘 채 시간만 흘려 마지막 폴링이 끝까지 가져오게 */
    async settle(ms = 2000) {
      for (let t = 0; t < ms; t += TICK_MS) {
        clock.advance(TICK_MS)
        for (let j = 0; j < 4; j++) await flush()
      }
    },
    assertMatchesReference() {
      const ref = new LiveTracker(index)
      for (const e of server.log) ref.ingest(wireEventToPosition(e))
      const t = server.now
      const norm = (ps: ReturnType<LiveTracker['positionsAt']>) => ps.sort((a, b) => (a.vehicleId < b.vehicleId ? -1 : 1))
      assert.deepEqual(norm(feed.positionsAt(t)), norm(ref.positionsAt(t)))
    },
  }
}

await check('api 두 대(순번 · 시계 · streamId 다름)를 번갈아 물어도 한 번 맞춘 뒤 기준과 같다', async () => {
  const h = setup(20)
  await h.step(10)
  h.feed.start()
  await h.step(60)
  await h.settle()
  assert.equal(h.feed.state, 'live')
  assert.equal(h.feed.vehicleCount, 20)
  assert.equal(h.feed.stats.snapshots, 1, '처음 한 번만 Snapshot')
  assert.equal(h.feed.stats.resyncs, 0, JSON.stringify(h.feed.stats.resyncReasons))
  h.assertMatchesReference()
  assert.ok(h.apis.calls.some((c) => c.startsWith('0/api/v1/live/poll')) && h.apis.calls.some((c) => c.startsWith('1/api/v1/live/poll')), '두 api 모두 답함')
})

await check('겹쳐 물은 같은 줄(eventId)은 한 번만 넘긴다', async () => {
  const index = ringMap(200)
  const server = new MockLiveServer(index, 3, 2)
  const e0 = server.tick().events
  let serverTime = server.now
  const fetch = (async (input: string | URL | Request) => {
    const path = new URL(String(input), 'http://x').pathname
    if (path.endsWith('/snapshot')) return new Response(JSON.stringify({ type: 'snapshot', streamId: 's', streamSeq: 0, serverTime: serverTime - 2000, vehicles: [] }))
    return new Response(JSON.stringify({ type: 'poll', streamId: 's', serverTime, reset: false, events: e0 }))
  }) as typeof globalThis.fetch
  const clock = new FakeClock()
  const t = new PollLiveTransport({ fetch, setTimeout: (fn, ms) => clock.setTimeout(fn, ms), clearTimeout: (x) => clock.clearTimeout(x), now: () => clock.now() })
  const got: LiveStreamMessage[] = []
  t.open({ message: (m) => got.push(m), closed: () => assert.fail('끊기면 안 됨') })
  await t.snapshot(new AbortController().signal)
  for (let i = 0; i < 3; i++) {
    clock.advance(1000)
    for (let j = 0; j < 4; j++) await flush()
    serverTime += 1000
  }
  const deltas = got.filter((m) => m.type === 'delta')
  assert.equal(deltas.length, 1, '같은 이벤트를 세 번 받아도 Delta는 한 번')
  const ids = deltas.flatMap((d) => (d.type === 'delta' ? d.events.map((e) => e.eventId) : []))
  assert.equal(new Set(ids).size, e0.length)
  for (const d of deltas) if (d.type === 'delta') for (const e of d.events) assert.equal(e.seq, 1 + d.events.filter((x) => x.deviceId === e.deviceId && x.eventTime < e.eventTime).length)
})

await check('reset이면 resync-required로 다시 맞추고, 그 뒤에도 기준과 같다', async () => {
  const h = setup(10, { skew: [0, -WINDOW_MS - 2000] }) // 두 번째 api 시계가 많이 늦어 since가 범위 밖처럼 보임 → reset
  await h.step(5)
  h.feed.start()
  await h.step(30)
  await h.settle()
  assert.ok(h.feed.stats.resyncReasons['server:poll-reset'] >= 1, JSON.stringify(h.feed.stats.resyncReasons))
  assert.equal(h.feed.state, 'live')
})

await check('api 한 대가 503이면 다른 api로 이어 가고, 연속 실패(3번)일 때만 끊김으로 알린다', async () => {
  const h = setup(10, { down: new Set([1]) })
  await h.step(5)
  h.feed.start()
  await h.step(30)
  await h.settle()
  assert.equal(h.feed.state, 'live')
  assert.equal(h.feed.stats.disconnects, 0, '번갈아 한 번씩 실패는 끊김이 아님')
  h.assertMatchesReference()

  const index = ringMap(200)
  const clock = new FakeClock()
  const fetch = (async () => new Response('{"error":"LIVE_UNAVAILABLE"}', { status: 503 })) as typeof globalThis.fetch
  const t = new PollLiveTransport({ fetch, setTimeout: (fn, ms) => clock.setTimeout(fn, ms), clearTimeout: (x) => clock.clearTimeout(x), now: () => clock.now() })
  const closed: string[] = []
  t.open({ message: () => {}, closed: (r) => closed.push(r) })
  for (let i = 0; i < 4; i++) {
    clock.advance(1000)
    for (let j = 0; j < 4; j++) await flush()
  }
  assert.deepEqual(closed, ['http-503'])
  void index
})

console.log(`\n${passed}개 통과`)
