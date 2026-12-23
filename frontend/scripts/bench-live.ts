// DSH-514 실시간 위치 계산(position/live.ts) 계산 비용 측정 — 지어낸 맵 · 지어낸 차량(실제 맵 · 로그 없음).
// 브라우저 렌더링 · 네트워크 처리량과 무관한 순수 계산(Node)만 잰다.
//   node --expose-gc scripts/bench-live.ts [--vehicles=5000] [--seconds=60]
import { LiveTracker } from '../src/map/position/live.ts'
import type { PositionEvent } from '../src/map/position/normalize.ts'
import { indexRailMap } from '../src/map/railMapIndex.ts'
import { parseRailMap } from '../src/map/validate.ts'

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

/**
 * 지어낸 맵: 노드 N개가 1 m 간격 큰 고리(i → i+1). 10번째 노드마다 분기 지름길(i → i+5, 길이 4 m)이 있어
 * 분기 노드가 N/10개. 실제 맵보다 크게 잡았다.
 */
const N = Math.max(20_000, VEHICLES * 4)
const nodes = Array.from({ length: N }, (_, i) => ({ id: i + 1, name: `n${i + 1}`, x: i * 1000, y: 0, zcu: null, zcuRole: 'none' as const }))
const links: { id: number; name: string; from: number; to: number; bay: string; length: number; curve: boolean }[] = []
for (let i = 0; i < N; i++) links.push({ id: links.length + 1, name: `l${links.length + 1}`, from: i + 1, to: ((i + 1) % N) + 1, bay: 'B', length: 1000, curve: false })
for (let i = 0; i + 5 < N; i += 10) links.push({ id: links.length + 1, name: `l${links.length + 1}`, from: i + 1, to: i + 6, bay: 'B', length: 4000, curve: false })
const t0 = performance.now()
const index = indexRailMap(
  parseRailMap({
    schemaVersion: 1,
    unit: 'mm',
    source: { format: 'bench', converter: 'bench@1', fileName: 'bench.xlsx', fileBytes: 1, modifiedAt: '2030-01-01T00:00:00Z', sha256: '0', loadedAt: '2030-01-01T00:00:00Z' },
    bounds: { minX: 0, minY: 0, maxX: N * 1000, maxY: 0 },
    idRules: { node: 'bench', link: 'bench' },
    nodes,
    links,
    bays: [{ id: 'B', kind: 'intrabay', neighbors: [], bounds: { minX: 0, minY: 0, maxX: N * 1000, maxY: 0 } }],
    equipment: [],
    ports: [],
    zcus: [],
    vehicleTypes: [],
    assumptions: [],
    warnings: [],
  }),
)
const mapMs = performance.now() - t0

// 차량: 고리 위 고르게, 3 m/s로 고리만 따라 돈다. 0.2초마다 상태 송신, 링크에 들어설 때 주행 명령, 처음에 계획 경로(노드 30개)
const T0 = Date.UTC(2030, 0, 1)
const STATUS_MS = 200
const SPEED = 3000
const ids = Array.from({ length: VEHICLES }, (_, i) => `OHT-${String(i + 1).padStart(4, '0')}`)
const startMm = ids.map((_, i) => Math.floor((i * N * 1000) / VEHICLES))
function* events(): Generator<PositionEvent> {
  let seq = 0
  for (let k = 0; k * STATUS_MS <= SECONDS * 1000; k++) {
    const t = T0 + k * STATUS_MS
    for (let v = 0; v < VEHICLES; v++) {
      const s = (startMm[v] + (SPEED * k * STATUS_MS) / 1000) % (N * 1000)
      const cur = Math.floor(s / 1000) + 1
      const next = (cur % N) + 1
      const remain = 1000 - (s % 1000)
      if (k === 0) yield { k: 'path', nodes: Array.from({ length: 30 }, (_, j) => ((cur - 1 + j) % N) + 1), v: ids[v], t, src: 'SIDEA', seq: ++seq }
      if (remain > 1000 - (SPEED * STATUS_MS) / 1000) yield { k: 'go', from: next, to: (next % N) + 1, stop: null, v: ids[v], t, src: 'SIDEA', seq: ++seq }
      yield { k: 'status', cur, next, dest: null, vel: SPEED, remain, v: ids[v], t, src: 'SIDEA', seq: ++seq }
    }
  }
}

const lt = new LiveTracker(index)
let count = 0
let ingestMs = 0
let lastT = T0
const frameMs: number[] = []
let batch: PositionEvent[] = []
const flush = () => {
  const a = performance.now()
  for (const e of batch) lt.ingest(e)
  ingestMs += performance.now() - a
  count += batch.length
  batch = []
}
for (const e of events()) {
  if (e.t !== lastT) {
    flush()
    // 한 송신 주기 사이 화면 프레임 몇 번(16 ms 간격)에 전체 차량 위치를 낸다
    for (let f = 0; f < 3; f++) {
      const a = performance.now()
      const n = lt.positionsAt(lastT + f * 16).length
      frameMs.push(performance.now() - a)
      if (n !== VEHICLES) throw new Error(`위치 수 ${n} ≠ ${VEHICLES}`)
    }
    lastT = e.t
  }
  batch.push(e)
}
flush()
// 메모리: 새 추적기에 차량마다 계획 경로(노드 30개) · 주행 명령 8개(보관 상한) · 상태 송신을 넣은 뒤 늘어난 heap
const h0 = heap()
const mem = new LiveTracker(index)
for (let v = 0; v < VEHICLES; v++) {
  const id = ids[v]
  const cur = Math.floor(startMm[v] / 1000) + 1
  mem.ingest({ k: 'path', nodes: Array.from({ length: 30 }, (_, j) => ((cur - 1 + j) % N) + 1), v: id, t: T0, src: 'SIDEA', seq: 0 })
  for (let g = 0; g < 8; g++) mem.ingest({ k: 'go', from: ((cur + g) % N) + 1, to: ((cur + g + 1) % N) + 1, stop: null, v: id, t: T0, src: 'SIDEA', seq: 0 })
  mem.ingest({ k: 'status', cur, next: (cur % N) + 1, dest: null, vel: SPEED, remain: 500, v: id, t: T0, src: 'SIDEA', seq: 0 })
}
const h1 = heap()
if (mem.size !== VEHICLES) throw new Error('메모리 측정 차량 수')
frameMs.sort((a, b) => a - b)
const q = (p: number) => frameMs[Math.min(frameMs.length - 1, Math.floor(p * (frameMs.length - 1)))].toFixed(2)
const r = (x: number) => Math.round(x * 100) / 100
console.log(
  JSON.stringify(
    {
      vehicles: VEHICLES,
      simulatedSeconds: SECONDS,
      map: { nodes: N, links: links.length, buildMs: Math.round(mapMs) },
      events: count,
      eventsPerSecondSimulated: Math.round(count / SECONDS),
      ingest: { totalMs: Math.round(ingestMs), usPerEvent: r((ingestMs * 1000) / count), eventsPerSecondCapacity: Math.round(count / (ingestMs / 1000)) },
      positionsAtAll: { frames: frameMs.length, p50Ms: q(0.5), p95Ms: q(0.95), p99Ms: q(0.99), maxMs: q(1), usPerVehicle: r((Number(q(0.5)) * 1000) / VEHICLES) },
      memory: { gcAvailable: !!gc, trackerHeapMB: r((h1 - h0) / 1e6), note: '차량마다 경로 30노드 · 명령 8개 · 상태 1개를 넣은 새 추적기', bytesPerVehicle: Math.round((h1 - h0) / VEHICLES) },
      stats: lt.stats,
      node: process.version,
    },
    null,
    1,
  ),
)
