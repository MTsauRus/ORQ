// DSH-514 실시간 스트림 수신(position/liveFeed.ts) 처리 비용 — 지어낸 맵 · 가짜 서버 · 가짜 시계(실제 맵 · 로그 없음).
// 수신 모듈 + 계산기의 순수 계산만 잰다. 브라우저 렌더링 · 실제 네트워크 · JSON 해석 · 서버 처리량은 포함하지 않는다.
//   node --expose-gc scripts/bench-live-feed.ts [--vehicles=5000] [--seconds=60]
import { LiveFeed } from '../src/map/position/liveFeed.ts'
import { FakeClock, MockLiveServer, MockTransport, TICK_MS, flush, ringMap } from './live-mock.ts'

const opts = process.argv.slice(2)
const opt = (name: string, d: number) => Number(opts.find((o) => o.startsWith(`--${name}=`))?.split('=')[1] ?? d)
const VEHICLES = opt('vehicles', 5000)
const SECONDS = opt('seconds', 60)
const gc = (globalThis as { gc?: () => void }).gc
const heap = () => {
  gc?.()
  gc?.()
  return process.memoryUsage().heapUsed
}
const r = (x: number) => Math.round(x * 100) / 100

const index = ringMap(Math.max(20_000, VEHICLES * 4))
const server = new MockLiveServer(index, VEHICLES, 7)
server.keepLog = false
for (let i = 0; i < 10; i++) server.tick()
const transport = new MockTransport(server)
const clock = new FakeClock(server.now)

const h0 = heap()
const feed = new LiveFeed(index, transport, { clock })
const s0 = performance.now()
feed.start()
await flush()
const snapshotMs = performance.now() - s0
if (feed.state !== 'live') throw new Error(`상태 ${feed.state}`)

const deltaMs: number[] = []
const frameMs: number[] = []
let events = 0
const ticks = Math.round((SECONDS * 1000) / TICK_MS)
for (let i = 0; i < ticks; i++) {
  const d = server.tick()
  const a = performance.now()
  transport.send(d)
  deltaMs.push(performance.now() - a)
  events += d.events.length
  clock.advance(TICK_MS)
  const b = performance.now()
  const n = feed.positionsAt(server.now).length
  frameMs.push(performance.now() - b)
  if (n !== VEHICLES) throw new Error(`위치 수 ${n}`)
}
if (feed.state !== 'live' || feed.stats.resyncs !== 0) throw new Error('정상 흐름에서 다시 맞춤이 생김')
const h1 = heap()
const q = (xs: number[], p: number) => {
  const a = [...xs].sort((x, y) => x - y)
  return r(a[Math.min(a.length - 1, Math.floor(p * (a.length - 1)))])
}
const total = deltaMs.reduce((s, x) => s + x, 0)
console.log(
  JSON.stringify(
    {
      vehicles: VEHICLES,
      simulatedSeconds: SECONDS,
      snapshot: { vehicles: feed.vehicleCount, applyMs: r(snapshotMs) },
      events,
      eventsPerSecondSimulated: Math.round(events / SECONDS),
      delta: { perTickEvents: Math.round(events / ticks), p50Ms: q(deltaMs, 0.5), p95Ms: q(deltaMs, 0.95), maxMs: q(deltaMs, 1), usPerEvent: r((total * 1000) / events), eventsPerSecondCapacity: Math.round(events / (total / 1000)) },
      positionsAtAll: { p50Ms: q(frameMs, 0.5), p95Ms: q(frameMs, 0.95) },
      memory: { gcAvailable: !!gc, feedHeapMB: r((h1 - h0) / 1e6), bytesPerVehicle: Math.round((h1 - h0) / VEHICLES), note: '수신 모듈 + 계산기(차량별 순번 · 상태)' },
      stats: feed.stats,
      node: process.version,
    },
    null,
    1,
  ),
)
