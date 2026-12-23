// DSH-514 실시간 위치 계산(position/live.ts) 검사(지어낸 맵 · 지어낸 이벤트). 실행: npm run test:map
// 인과성(미래 이벤트와 무관) · 링크 따라 밀기 · 분기에서 고르지 않기 · 명령/경로로 분기 정하기 · 허가 대기 · 예측 상한 · 정차 판정 · 중복/늦은/지난 관측 · 무수신 · 초기화.
import assert from 'node:assert/strict'

import { LiveTracker, type LivePosition } from '../src/map/position/live.ts'
import type { PositionEvent, PositionEventBody } from '../src/map/position/normalize.ts'
import { indexRailMap } from '../src/map/railMapIndex.ts'
import { parseRailMap } from '../src/map/validate.ts'

let passed = 0
function check(name: string, fn: () => void) {
  fn()
  passed++
  console.log(`ok - ${name}`)
}

/**
 * 지어낸 맵(일방통행, mm):
 *   1(0,0) → 2(1000,0) → 4(1000,1000) → 5(0,2000) → 1
 *   1 → 3(0,1000) → 4                 노드 1은 분기(1→2, 1→3), 노드 4는 합류
 *   7(5000,0) → 8(6000,0)             막다른 레일
 */
const NODES: [number, number, number][] = [
  [1, 0, 0],
  [2, 1000, 0],
  [3, 0, 1000],
  [4, 1000, 1000],
  [5, 0, 2000],
  [7, 5000, 0],
  [8, 6000, 0],
]
const LINKS: [number, number, number][] = [
  [101, 1, 2],
  [102, 2, 4],
  [103, 1, 3],
  [104, 3, 4],
  [105, 4, 5],
  [106, 5, 1],
  [107, 7, 8],
]
const nodePos = new Map(NODES.map(([id, x, y]) => [id, { x, y }]))
const index = indexRailMap(
  parseRailMap({
    schemaVersion: 1,
    unit: 'mm',
    source: { format: 'test', converter: 'test@1', fileName: 'test.xlsx', fileBytes: 1, modifiedAt: '2030-01-01T00:00:00Z', sha256: '0', loadedAt: '2030-01-01T00:00:00Z' },
    bounds: { minX: 0, minY: 0, maxX: 6000, maxY: 2000 },
    idRules: { node: 'test', link: 'test' },
    nodes: NODES.map(([id, x, y]) => ({ id, name: `n${id}`, x, y, zcu: null, zcuRole: 'none' })),
    links: LINKS.map(([id, from, to]) => {
      const a = nodePos.get(from)!
      const b = nodePos.get(to)!
      return { id, name: `l${id}`, from, to, bay: 'B', length: Math.max(1, Math.round(Math.hypot(b.x - a.x, b.y - a.y))), curve: false }
    }),
    bays: [{ id: 'B', kind: 'intrabay', neighbors: [], bounds: { minX: 0, minY: 0, maxX: 6000, maxY: 2000 } }],
    equipment: [],
    ports: [],
    zcus: [],
    vehicleTypes: [],
    assumptions: [],
    warnings: [],
  }),
)

const T0 = Date.UTC(2030, 0, 1)
let seq = 0
const ev = (v: string, dt: number, body: PositionEventBody): PositionEvent => ({ ...body, v, t: T0 + dt, src: 'SIDEA', seq: ++seq }) as PositionEvent
const status = (v: string, dt: number, cur: number, next: number | null, remain: number | null, vel: number) =>
  ev(v, dt, { k: 'status', cur, next, dest: null, vel, remain })
const at = (p: LivePosition | null) => {
  assert.ok(p)
  return p.place
}

check('관측 전에는 위치 없음, 링크 위 상태 송신은 그 자리(관측)', () => {
  const lt = new LiveTracker(index)
  assert.equal(lt.positionOf('A', T0), null)
  assert.equal(lt.ingest(status('A', 0, 1, 2, 800, 0)), 'accepted')
  const p = lt.positionOf('A', T0 + 500)!
  assert.deepEqual(p.place, { link: 101, offset: 200 })
  assert.equal(p.kind, 'observed')
  assert.equal(p.state, 'stopped')
})

check('주행 중이면 속도 × 경과 시간만큼 링크를 따라 민다(추정)', () => {
  const lt = new LiveTracker(index)
  lt.ingest(status('A', 0, 1, 2, 800, 1000))
  const p = lt.positionOf('A', T0 + 300)!
  assert.deepEqual(p.place, { link: 101, offset: 500 })
  assert.equal(p.kind, 'estimated')
  assert.equal(p.state, 'moving')
  assert.equal(p.extrapolatedMm, 300)
  assert.equal(p.observedAt, T0)
})

check('한 갈래 노드는 다음 링크로 넘어간다', () => {
  const lt = new LiveTracker(index)
  lt.ingest(status('A', 0, 1, 2, 200, 1000))
  // 200 mm 남은 뒤 2 → 4(1000 mm)로 300 mm
  assert.deepEqual(at(lt.positionOf('A', T0 + 500)), { link: 102, offset: 300 })
})

check('분기인데 명령 · 경로가 없으면 고르지 않고 분기 노드에 멈춘다', () => {
  const lt = new LiveTracker(index)
  lt.ingest(status('A', 0, 5, 1, 100, 1000))
  const p = lt.positionOf('A', T0 + 1000)!
  assert.deepEqual(p.place, { node: 1 })
  assert.equal(p.stopReason, 'ambiguous')
  assert.equal(p.extrapolatedMm, 100)
})

check('분기에서 주행 명령이 있으면 그 링크로', () => {
  const lt = new LiveTracker(index)
  lt.ingest(ev('A', -50, { k: 'go', from: 1, to: 3, stop: 3 }))
  lt.ingest(status('A', 0, 5, 1, 100, 1000))
  assert.deepEqual(at(lt.positionOf('A', T0 + 400)), { link: 103, offset: 300 })
})

check('분기에서 명령이 없으면 계획 경로로', () => {
  const lt = new LiveTracker(index)
  lt.ingest(ev('A', -50, { k: 'path', nodes: [5, 1, 2, 4] }))
  lt.ingest(status('A', 0, 5, 1, 100, 1000))
  assert.deepEqual(at(lt.positionOf('A', T0 + 400)), { link: 101, offset: 300 })
})

check('통과 허가를 기다리는 노드 앞에서 멈추고, 닿으면 대기 상태', () => {
  const lt = new LiveTracker(index)
  lt.ingest(ev('A', 0, { k: 'pass-wait', link: 101, node: 2, by: 'zcu', holder: 'B', zcu: null }))
  lt.ingest(status('A', 0, 1, 2, 300, 1000))
  const before = lt.positionOf('A', T0 + 100)!
  assert.equal(before.state, 'moving')
  const p = lt.positionOf('A', T0 + 1000)!
  assert.deepEqual(p.place, { node: 2 })
  assert.equal(p.stopReason, 'wait-node')
  assert.equal(p.state, 'waiting')
  lt.ingest(ev('A', 1100, { k: 'pass-ok', link: 101, node: 2, waitMs: 800 }))
  assert.deepEqual(at(lt.positionOf('A', T0 + 1000)), { link: 102, offset: 700 })
})

check('예측은 maxExtrapolationMs까지만(설정 가능), 그 뒤는 그 자리', () => {
  const lt = new LiveTracker(index, { maxExtrapolationMs: 400 })
  lt.ingest(status('A', 0, 2, 4, 1000, 1000))
  const p1 = lt.positionOf('A', T0 + 400)!
  const p2 = lt.positionOf('A', T0 + 900)!
  assert.deepEqual(p1.place, { link: 102, offset: 400 })
  assert.deepEqual(p2.place, p1.place)
  assert.equal(p1.predictionLimited, false)
  assert.equal(p2.predictionLimited, true)
})

check('링크 수 상한과 막다른 노드', () => {
  const lt = new LiveTracker(index, { maxLinksAhead: 1, maxExtrapolationMs: 10_000 })
  lt.ingest(status('A', 0, 2, 4, 100, 1000))
  const p = lt.positionOf('A', T0 + 5000)!
  assert.deepEqual(p.place, { node: 5 })
  assert.equal(p.stopReason, 'max-links')
  lt.ingest(status('B', 0, 7, 8, 100, 1000))
  const q = lt.positionOf('B', T0 + 1000)!
  assert.deepEqual(q.place, { node: 8 })
  assert.equal(q.stopReason, 'dead-end')
})

check('정차: 속도 0 · 다음 노드 = 현재 노드(속도 값이 있어도) · 도착. 일시정지 기록만으로는 멈추지 않음', () => {
  const lt = new LiveTracker(index)
  lt.ingest(status('A', 0, 2, 2, 0, 37))
  const p = lt.positionOf('A', T0 + 1000)!
  assert.deepEqual(p.place, { node: 2 })
  assert.equal(p.state, 'stopped')
  lt.ingest(status('B', 0, 1, 2, 800, 1000))
  assert.equal(lt.ingest(ev('B', 10, { k: 'pause', phase: 'start', reason: 'lidar' })), 'ignored')
  assert.equal(lt.positionOf('B', T0 + 500)!.state, 'moving')
  lt.ingest(status('B', 600, 1, 2, 100, 0))
  assert.equal(lt.positionOf('B', T0 + 900)!.state, 'stopped')
  assert.deepEqual(at(lt.positionOf('B', T0 + 900)), { link: 101, offset: 900 })
  lt.ingest(ev('C', 0, { k: 'arrival', node: 4 }))
  assert.equal(lt.positionOf('C', T0 + 500)!.state, 'stopped')
})

check('재출발: 정차 뒤 주행 상태 송신이 오면 다시 민다', () => {
  const lt = new LiveTracker(index)
  lt.ingest(ev('A', 0, { k: 'arrival', node: 2 }))
  lt.ingest(status('A', 1000, 2, 4, 1000, 500))
  assert.deepEqual(at(lt.positionOf('A', T0 + 1200)), { link: 102, offset: 100 })
})

check('노드 통과(through)는 그 노드에서 마지막 속도로 이어 민다', () => {
  const lt = new LiveTracker(index)
  lt.ingest(status('A', 0, 1, 2, 100, 1000))
  lt.ingest(ev('A', 100, { k: 'through', link: 101, from: 1, to: 2 }))
  const p = lt.positionOf('A', T0 + 300)!
  assert.equal(p.observedAt, T0 + 100)
  assert.deepEqual(p.place, { link: 102, offset: 200 })
})

check('중복 · 늦게 온 관측 · 이미 지난 자리', () => {
  const lt = new LiveTracker(index)
  const e = status('A', 100, 1, 2, 500, 1000)
  assert.equal(lt.ingest(e), 'accepted')
  assert.equal(lt.ingest({ ...e, seq: 999 }), 'duplicate')
  assert.equal(lt.ingest(status('A', 50, 1, 2, 600, 1000)), 'late')
  assert.equal(lt.ingest(status('A', 200, 1, 2, 700, 1000)), 'stale') // 같은 링크에서 뒤로
  assert.equal(lt.ingest(status('A', 300, 5, 1, 10, 1000)), 'stale') // 들어오던 링크
  assert.equal(lt.ingest(status('A', 400, 1, 2, 300, 1000)), 'accepted')
  assert.equal(lt.ingest(status('A', 500, 99, 2, 300, 1000)), 'unknown')
  assert.deepEqual({ ...lt.stats, events: 0 }, { events: 0, accepted: 2, duplicate: 1, late: 1, stale: 2, unknown: 1, ignored: 0 })
})

check('무수신: offlineMs 넘게 아무 로그도 없으면 offline, 수신 기록만 와도 살아 있음', () => {
  const lt = new LiveTracker(index, { offlineMs: 1000 })
  lt.ingest(status('A', 0, 2, 2, 0, 0))
  assert.equal(lt.positionOf('A', T0 + 1500)!.state, 'offline')
  lt.ingest(ev('A', 1400, { k: 'heard' }))
  assert.equal(lt.positionOf('A', T0 + 1500)!.state, 'stopped')
})

check('차량별 독립 · 초기화', () => {
  const lt = new LiveTracker(index)
  lt.ingest(status('A', 0, 1, 2, 800, 1000))
  lt.ingest(status('B', 0, 2, 2, 0, 0))
  assert.equal(lt.size, 2)
  assert.equal(lt.positionsAt(T0 + 100).length, 2)
  lt.reset('A')
  assert.equal(lt.positionOf('A', T0), null)
  assert.ok(lt.positionOf('B', T0))
  lt.reset()
  assert.equal(lt.size, 0)
})

check('허가 기록이 빠져도 대기 노드를 지난 관측이 오면 대기가 풀린다', () => {
  const lt = new LiveTracker(index)
  lt.ingest(ev('A', 0, { k: 'pass-wait', link: 101, node: 2, by: 'zcu', holder: null, zcu: null }))
  lt.ingest(status('A', 0, 1, 2, 300, 1000))
  lt.ingest(status('A', 500, 2, 4, 800, 1000)) // 노드 2를 지나 다음 링크 위
  lt.ingest(status('A', 700, 2, 4, 600, 0))
  assert.equal(lt.positionOf('A', T0 + 800)!.state, 'stopped')
})

check('같은 시각 통과 뒤 정지 상태 송신은 중복이 아니다(속도 · 정지 반영)', () => {
  const lt = new LiveTracker(index)
  lt.ingest(status('A', 0, 1, 2, 100, 1000))
  lt.ingest(ev('A', 100, { k: 'through', link: 101, from: 1, to: 2 }))
  assert.equal(lt.ingest(status('A', 100, 2, null, null, 0)), 'accepted')
  const p = lt.positionOf('A', T0 + 600)!
  assert.equal(p.state, 'stopped')
  assert.deepEqual(p.place, { node: 2 })
})

check('지난 자리로 버린 상태 송신도 속도 · 정지 여부는 반영한다', () => {
  const lt = new LiveTracker(index)
  lt.ingest(status('A', 0, 1, 2, 500, 1000))
  assert.equal(lt.ingest(status('A', 100, 1, null, null, 0)), 'stale') // 링크 출발 노드 = 지나온 자리
  const p = lt.positionOf('A', T0 + 1000)!
  assert.equal(p.state, 'stopped')
  assert.deepEqual(p.place, { link: 101, offset: 500 })
})

check('고리라 경로에 같은 분기 노드가 두 번 있으면 경로로 고르지 않는다', () => {
  const lt = new LiveTracker(index)
  lt.ingest(ev('A', -50, { k: 'path', nodes: [1, 2, 4, 5, 1, 3, 4] }))
  lt.ingest(status('A', 0, 5, 1, 100, 1000))
  const p = lt.positionOf('A', T0 + 400)!
  assert.deepEqual(p.place, { node: 1 })
  assert.equal(p.stopReason, 'ambiguous')
})

check('이미 지난 분기의 주행 명령은 지워 다음 바퀴에 쓰지 않는다', () => {
  const lt = new LiveTracker(index)
  lt.ingest(ev('A', -50, { k: 'go', from: 1, to: 3, stop: 3 }))
  lt.ingest(status('A', 0, 1, 3, 900, 1000)) // 분기 1을 지나 1 → 3 위
  lt.ingest(status('A', 5000, 5, 1, 100, 1000)) // 한 바퀴 돌아 다시 분기 앞
  const p = lt.positionOf('A', T0 + 5400)!
  assert.deepEqual(p.place, { node: 1 })
  assert.equal(p.stopReason, 'ambiguous')
})

check('설정값 검사: 음수 · NaN은 거부', () => {
  assert.throws(() => new LiveTracker(index, { maxExtrapolationMs: -1 }), RangeError)
  assert.throws(() => new LiveTracker(index, { offlineMs: Number.NaN }), RangeError)
})

check('인과성: 시각 T까지의 결과는 T 뒤 이벤트가 달라도 같다', () => {
  // 같은 과거, 다른 미래(A는 1→2로, B는 1→3으로 가고 멈춤). 시각 순으로 넣으며 매 100ms 위치를 잰다
  const past = [status('X', 0, 5, 1, 900, 1000), ev('X', 300, { k: 'heard' })]
  const futureA = [ev('X', 950, { k: 'go', from: 1, to: 2, stop: 2 }), status('X', 1200, 1, 2, 800, 1000)]
  const futureB = [ev('X', 950, { k: 'go', from: 1, to: 3, stop: 3 }), status('X', 1200, 1, 3, 800, 0), ev('X', 1300, { k: 'arrival', node: 3 })]
  const run = (events: PositionEvent[]) => {
    const lt = new LiveTracker(index)
    const out: string[] = []
    let i = 0
    for (let t = T0; t <= T0 + 2000; t += 100) {
      while (i < events.length && events[i].t <= t) lt.ingest(events[i++])
      const p = lt.positionOf('X', t)
      assert.ok(!p || (p.observedAt <= t && (p.lastHeardAt ?? -Infinity) <= t))
      out.push(JSON.stringify(p))
    }
    return out
  }
  const a = run([...past, ...futureA])
  const b = run([...past, ...futureB])
  const cut = 9 // T0 + 900까지는 두 미래가 아직 오지 않았다
  assert.deepEqual(a.slice(0, cut + 1), b.slice(0, cut + 1))
  assert.notDeepEqual(a.slice(cut + 1), b.slice(cut + 1))
})

console.log(`\n${passed}개 통과`)
