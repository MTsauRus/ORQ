// DSH-514 3단계 차량 위치 계산 검사(지어낸 맵 · 지어낸 로그). 실행: npm run test:map
// 로그 정규화 · 중복 제거 · 관측/명령/추정 구분 · 방향 그래프 경로 복원 · 복수/끊긴 경로 · 순서 뒤섞임 · 재생 시계 · 차량 배치/선택 · 성능.
import assert from 'node:assert/strict'

import { OFFLINE_MS, evaluatePositions, positionAt, positionsAt } from '../src/map/position/estimator.ts'
import { normalizeRecord, sortAndDedupe, toEvent, type PositionEvent, type PositionEventBody, type RawRecord } from '../src/map/position/normalize.ts'
import { PlaybackClock } from '../src/map/position/playback.ts'
import { routeBetween } from '../src/map/position/route.ts'
import { buildTimelines } from '../src/map/position/timeline.ts'
import { hitVehicle, hitVehicles, layoutVehicles, nextVehicleAt } from '../src/map/position/vehicleLayer.ts'
import { indexRailMap } from '../src/map/railMapIndex.ts'
import { parseRailMap } from '../src/map/validate.ts'
import type { Viewport } from '../src/map/viewport.ts'

let passed = 0
function check(name: string, fn: () => void) {
  fn()
  passed++
  console.log(`ok - ${name}`)
}

/**
 * 지어낸 맵(일방통행):
 *   1(0,0) → 2(1000,0) → 4(1000,1000) → 5(0,2000) → 1      두 갈래 1→2→4, 1→3→4는 길이가 같다(경로 둘)
 *   1 → 3(0,1000) → 4                                         2 → 4는 하나뿐
 *   7(5000,0) → 8(6000,0)                                     따로 떨어진 레일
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
const map = parseRailMap({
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
})
const index = indexRailMap(map)

const T0 = Date.parse('2030-01-01T00:00:00Z')
let seq = 0
function ev(v: string, dtMs: number, body: PositionEventBody, src = 'SIDEA'): PositionEvent {
  return { ...body, v, t: T0 + dtMs, src, seq: seq++ }
}
const status = (cur: number, next: number | null, remain: number | null, vel: number | null = 1000) =>
  ({ k: 'status', cur, next, dest: null, vel, remain }) as PositionEventBody
const through = (link: number, from: number, to: number) => ({ k: 'through', link, from, to }) as PositionEventBody

function timelineOf(events: PositionEvent[], v = 'V1') {
  const { events: sorted } = sortAndDedupe(events)
  const { timelines, summary } = buildTimelines(index, sorted)
  return { tl: timelines.get(v)!, timelines, summary }
}

// ── 1. 정규화 ────────────────────────────────────────
check('로그 한 줄 정규화: 위치와 관계없는 줄은 무시, 필드가 없으면 오류(필드 이름), 시각이 틀리면 버림', () => {
  const base: RawRecord = { vehicleId: 'V1', logType: 'SIDEA', time: '2030-01-01T00:00:01.000Z', grp: 'MOT', ev: 'GATE_CHECK', data: { gate: 'through', edge_id: 101, src_point: 1, dst_point: 2 } }
  assert.deepEqual(normalizeRecord(base), { ok: true, body: { k: 'through', link: 101, from: 1, to: 2 } })
  assert.deepEqual(normalizeRecord({ ...base, data: { gate: 'through', src_point: 1, dst_point: 2 } }), { ok: false, reason: 'edge_id' })
  assert.deepEqual(normalizeRecord({ ...base, grp: 'COM', ev: 'LINK_STATE', data: {} }), { ok: true, body: null })
  // 통과 대기 · 허가는 위치가 아니라 상태
  const wait = normalizeRecord({ ...base, data: { gate: 'blocked', edge_id: 102, node: 4, by: 'zcu', holder: 'V9', zcu: 'Z1' } })
  assert.equal(wait.ok && wait.body?.k, 'pass-wait')
  assert.equal(toEvent({ ...base, time: 'not-a-time' }, { k: 'heard' }, 1), null)
  const go = normalizeRecord({ ...base, ev: 'MOVE_ORDER', data: { step: 'add', src_point: 2, dst_point: 4, halt_point: 4, aux_point: 2 } })
  assert.deepEqual(go, { ok: true, body: { k: 'go', from: 2, to: 4, stop: 4 } })
})

// ── 2. 차량 분리 · 중복 제거 · 순서 뒤섞임 ─────────────────
check('차량 ID별로 나뉘고, SIDEA · SIDEB에 같은 주행 명령이 두 번 기록돼도 하나만 남는다', () => {
  const events = [
    ev('V1', 0, status(1, 2, 1000)),
    ev('V2', 0, status(3, 4, 1000)),
    ev('V1', 5, { k: 'go', from: 1, to: 2, stop: 2 }, 'SIDEA'),
    ev('V1', 15, { k: 'go', from: 1, to: 2, stop: 2 }, 'SIDEB'),
    ev('V1', 5000, { k: 'go', from: 1, to: 2, stop: 2 }, 'SIDEA'), // 5초 뒤 같은 명령은 새 명령
  ]
  const { events: deduped, duplicates } = sortAndDedupe(events)
  assert.equal(duplicates, 1)
  assert.equal(deduped.filter((e) => e.k === 'go').length, 2)
  const { timelines } = buildTimelines(index, deduped)
  assert.deepEqual([...timelines.keys()].sort(), ['V1', 'V2'])
  assert.equal(timelines.get('V1')!.anchors.length, 1)
  assert.equal(timelines.get('V2')!.anchors.length, 1)
})

check('시간 순서가 뒤섞인 입력도 정렬 뒤 같은 결과', () => {
  const events = [ev('V1', 0, through(101, 1, 2)), ev('V1', 4000, status(2, 4, 500)), ev('V1', 10_000, through(102, 2, 4)), ev('V1', 20_000, through(105, 4, 5))]
  const a = timelineOf(events).tl
  const b = timelineOf([...events].reverse()).tl
  assert.deepEqual(b.anchors, a.anchors)
  for (const t of [0, 2000, 7000, 15_000, 25_000]) assert.deepEqual(positionAt(index, b, T0 + t), positionAt(index, a, T0 + t))
})

// ── 3. 관측 · 명령 · 추정 ─────────────────────────────
check('주행 명령의 목적지는 위치가 아니다: 관측 전에는 위치 없음, 관측 뒤에는 관측 자리 + 명령 목적지 정보', () => {
  const onlyCmd = timelineOf([ev('V1', 0, { k: 'go', from: 1, to: 2, stop: 4 })]).tl
  assert.equal(positionAt(index, onlyCmd, T0 + 1000), null)
  const tl = timelineOf([ev('V1', 0, status(1, null, null, 0)), ev('V1', 100, { k: 'go', from: 1, to: 2, stop: 4 })]).tl
  const p = positionAt(index, tl, T0 + 500)!
  assert.equal(p.kind, 'observed')
  assert.deepEqual(p.place, { node: 1 })
  assert.equal(p.commanded?.node, 4)
  assert.equal(p.state, 'stopped')
})

check('두 관측 사이는 레일 경로 위 보간(추정), 마지막 관측 뒤로는 움직이지 않고, 로그가 끊기면 무수신', () => {
  const tl = timelineOf([ev('V1', 0, through(101, 1, 2)), ev('V1', 10_000, through(102, 2, 4))]).tl
  const mid = positionAt(index, tl, T0 + 5000)!
  assert.equal(mid.kind, 'estimated')
  assert.deepEqual(mid.place, { link: 102, offset: 500 })
  assert.equal(mid.estimate?.routeSource, 'direct-link')
  assert.equal(mid.estimate?.fraction, 0.5)
  assert.equal(mid.state, 'moving')
  assert.equal(mid.headingLink, 102)
  const atObs = positionAt(index, tl, T0 + 10_000)!
  assert.equal(atObs.kind, 'observed')
  assert.deepEqual(atObs.place, { node: 4 })
  const after = positionAt(index, tl, T0 + 10_000 + OFFLINE_MS - 1)!
  assert.deepEqual(after.place, { node: 4 })
  assert.equal(after.kind, 'observed')
  assert.equal(positionAt(index, tl, T0 + 10_000 + OFFLINE_MS + 1)!.state, 'offline')
})

check('상태 송신의 남은 거리로 링크 위 관측 자리, 지나온 자리를 늦게 알려 준 관측은 뺀다', () => {
  const { tl, summary } = timelineOf([
    ev('V1', 0, status(2, 4, 300)), // 링크 102 위 700mm
    ev('V1', 1000, through(102, 2, 4)), // 4 도착
    ev('V1', 1050, status(2, 4, 100)), // 늦게 온 상태 송신(4 이전 자리) → 제외
    ev('V1', 3000, status(4, 5, 1000)),
  ])
  assert.deepEqual(tl.anchors[0].place, { link: 102, offset: 700 })
  assert.equal(tl.anchors[0].source, 'status-remain')
  assert.equal(summary.staleDropped, 1)
  assert.equal(tl.anchors.length, 3)
})

check('통과 대기 구간은 구간 대기 상태(막은 차량 포함), 허가가 오면 끝', () => {
  const tl = timelineOf([
    ev('V1', 0, status(2, 4, 600, 0)),
    ev('V1', 100, { k: 'pass-wait', link: 102, node: 4, by: 'zcu', holder: 'V9', zcu: 'Z1' }),
    ev('V1', 3000, status(2, 4, 600, 0)),
    ev('V1', 5000, { k: 'pass-ok', link: 102, node: 4, waitMs: 4900 }),
    ev('V1', 5200, status(2, 4, 500, 800)),
  ]).tl
  const w = positionAt(index, tl, T0 + 2000)!
  assert.equal(w.state, 'waiting')
  assert.deepEqual(w.waiting, { by: 'zcu', holder: 'V9', zcu: 'Z1' })
  assert.notEqual(positionAt(index, tl, T0 + 5300)!.state, 'waiting')
})

// ── 4 · 5 · 6. 경로 복원 ───────────────────────────────
check('방향 그래프 최단 경로: 2 → 5는 2→4→5(추정), 4 → 2는 거꾸로 못 가고 4→5→1→2로 돈다', () => {
  const r = routeBetween(index, { node: 2 }, { node: 5 }, [], 1e9)
  assert.ok(r.ok)
  assert.equal(r.source, 'graph-shortest')
  assert.deepEqual(r.segments.map((s) => s.link), [102, 105])
  const back = routeBetween(index, { node: 4 }, { node: 2 }, [], 1e9)
  assert.ok(back.ok)
  assert.deepEqual(back.segments.map((s) => s.link), [105, 106, 101])
})

check('로그 경로(MOT/ROUTE_PLAN)가 있으면 그 경로를 쓴다(같은 길이 갈래도 정해짐)', () => {
  const r = routeBetween(index, { node: 1 }, { node: 4 }, [[5, 1, 3, 4, 5]], 1e9)
  assert.ok(r.ok)
  assert.equal(r.source, 'log-path')
  assert.deepEqual(r.segments.map((s) => s.link), [103, 104])
})

check('길이가 같은 경로가 둘이면 정하지 않는다: 앞 관측 자리에 두고 이유를 남긴다', () => {
  assert.deepEqual(routeBetween(index, { node: 1 }, { node: 4 }, [], 1e9), { ok: false, issue: 'ambiguous' })
  const tl = timelineOf([ev('V1', 0, { k: 'arrival', node: 1 }), ev('V1', 10_000, { k: 'arrival', node: 4 })]).tl
  const p = positionAt(index, tl, T0 + 5000)!
  assert.equal(p.kind, 'observed')
  assert.deepEqual(p.place, { node: 1 })
  assert.equal(p.issue, 'ambiguous')
  assert.equal(p.estimate, undefined)
})

check('갈림길이 경로 중간에 있어도 길이가 똑같은 두 경로를 잡는다(정확한 동점)', () => {
  // 5 → 4: 5→1→2→4와 5→1→3→4가 길이 동일(갈림길이 출발 바로 뒤가 아니라 한 칸 뒤)
  assert.deepEqual(routeBetween(index, { node: 5 }, { node: 4 }, [], 1e9), { ok: false, issue: 'ambiguous' })
})

check('조금 뒤를 가리키는 늦은 관측은 고리 한 바퀴로 보간하지 않고 뺀다', () => {
  // 링크 102 위 700mm 관측 뒤 30초 후 같은 링크 600mm(100mm 뒤) — 앞으로 가려면 고리를 한 바퀴 돌아야 한다
  const { tl, summary } = timelineOf([ev('V1', 0, status(2, 4, 300)), ev('V1', 30_000, status(2, 4, 400))])
  assert.equal(summary.staleDropped, 1)
  assert.equal(tl.anchors.length, 1)
})

check('허가 기록이 빠져도 기다리던 노드에 닿으면 대기는 끝난다', () => {
  const tl = timelineOf([
    ev('V1', 0, status(2, 4, 600, 0)),
    ev('V1', 100, { k: 'pass-wait', link: 102, node: 4, by: 'ocs', holder: null, zcu: null }),
    ev('V1', 3000, through(102, 2, 4)),
    ev('V1', 9000, status(4, 5, 1414, 0)),
  ]).tl
  assert.equal(positionAt(index, tl, T0 + 1000)!.state, 'waiting')
  assert.equal(positionAt(index, tl, T0 + 9500)!.state, 'stopped')
})

check('이어지지 않은 레일 · 시간 안에 갈 수 없는 거리는 보간하지 않고 이유를 남긴다', () => {
  const tl = timelineOf([ev('V1', 0, { k: 'arrival', node: 1 }), ev('V1', 10_000, { k: 'arrival', node: 7 })]).tl
  const p = positionAt(index, tl, T0 + 5000)!
  assert.equal(p.issue, 'unreachable')
  assert.deepEqual(p.place, { node: 1 })
  // 2 → 5는 약 2.4 m — 허용 거리 1 m면 시간 안에 못 감(갈 수는 있으므로 unreachable이 아니라 too-far)
  assert.deepEqual(routeBetween(index, { node: 2 }, { node: 5 }, [], 1000), { ok: false, issue: 'too-far' })
})

check('검증 집계: 레일 밖 0, 관측 · 추정 비율과 경로 출처를 센다', () => {
  const { timelines } = timelineOf([ev('V1', 0, through(101, 1, 2)), ev('V1', 10_000, through(102, 2, 4)), ev('V1', 20_000, { k: 'arrival', node: 5 })])
  const s = evaluatePositions(index, timelines.values(), T0, T0 + 20_000, 1000)
  assert.equal(s.offRail, 0)
  assert.equal(s.samples, 21)
  assert.equal(s.observed + s.estimated, 21)
  assert.deepEqual(s.pairs, { 'direct-link': 2 })
})

// ── 8 · 9. 재생 시계 ──────────────────────────────────
check('재생 시계: 로그 시각은 흐른 시간 × 배속, 프레임 간격과 무관, 끝에서 멈춤, 끝에서 재생하면 처음부터', () => {
  const run = (frameMs: number) => {
    const c = new PlaybackClock(0, 60_000)
    c.play(0)
    for (let now = frameMs; now <= 3000; now += frameMs) c.tick(now)
    c.setSpeed(5, 3000)
    for (let now = 3000 + frameMs; now <= 5000; now += frameMs) c.tick(now)
    return c.tick(5000)
  }
  assert.equal(run(16), 3000 + 2000 * 5)
  assert.equal(run(100), 3000 + 2000 * 5)
  const c = new PlaybackClock(1000, 2000)
  c.play(0)
  assert.equal(c.tick(5000), 2000)
  assert.equal(c.playing, false)
  c.play(6000)
  assert.equal(c.time, 1000)
  c.pause(6500)
  assert.equal(c.time, 1500)
  assert.equal(c.tick(9000), 1500)
  c.seek(99_999)
  assert.equal(c.time, 2000)
  c.seek(1200)
  c.setSpeed(10, 9000)
  c.play(9000)
  assert.equal(c.tick(9050), 1700)
})

// ── 10. 차량 배치 · 선택 ──────────────────────────────
check('같은 자리 차량은 펼쳐서 각각 고를 수 있고, 진행 방향은 링크 방향', () => {
  const v: Viewport = { left: -500, top: 2500, scale: 0.1 } // 1m = 100px(펼침 축척)
  const size = { width: 800, height: 400 }
  const pos = (id: string, place: { node: number } | { link: number; offset: number }, headingLink?: number) => ({
    vehicleId: id,
    kind: 'observed' as const,
    place,
    at: T0,
    observedAt: T0,
    state: 'stopped' as const,
    headingLink,
  })
  const layout = layoutVehicles(index, v, size, [pos('A', { link: 101, offset: 500 }, 101), pos('B', { link: 101, offset: 500 }, 101), pos('C', { node: 5 })])
  const [a, b, c] = ['A', 'B', 'C'].map((id) => layout.find((o) => o.position.vehicleId === id)!)
  assert.equal(a.stacked, 2)
  assert.equal(c.stacked, 1)
  assert.ok(Math.hypot(a.x - b.x, a.y - b.y) >= 8)
  assert.equal(hitVehicle(layout, a.x, a.y), 'A')
  assert.equal(hitVehicle(layout, b.x, b.y), 'B')
  assert.equal(hitVehicle(layout, c.x + 30, c.y), null)
  // 펼친 이웃은 돌아가며 고르기 후보가 아니다: A를 고른 채 B를 누르면 B
  assert.deepEqual(hitVehicles(layout, b.x, b.y), ['B'])
  assert.equal(nextVehicleAt(hitVehicles(layout, b.x, b.y), 'A'), 'B')
  // 펼치지 않는 축척(전체 보기)에서 같은 픽셀에 겹친 차량은 다시 누를 때마다 돌아가며 고른다
  const farLayout = layoutVehicles(index, { left: -500, top: 2500, scale: 0.002 }, size, [pos('B', { link: 101, offset: 500 }, 101), pos('A', { link: 101, offset: 500 }, 101)])
  const cand = hitVehicles(farLayout, farLayout[0].x, farLayout[0].y)
  assert.deepEqual(cand, ['A', 'B'])
  assert.equal(nextVehicleAt(cand, null), 'A')
  assert.equal(nextVehicleAt(cand, 'A'), 'B')
  assert.equal(nextVehicleAt(cand, 'B'), 'A')
  assert.equal(nextVehicleAt(cand, 'Z'), 'A')
  // 링크 101은 +X 방향 → 화면 오른쪽, 펼침은 진행 방향과 직각(세로)
  assert.ok(a.hx > 0.99 && Math.abs(a.hy) < 1e-9)
  assert.ok(Math.abs(a.x - b.x) < 1e-9 && Math.abs(a.y - b.y) >= 8)
  // 세로 링크(105: 4 → 5는 대각, 102: 2 → 4는 +Y)의 펼침은 가로
  const vert = layoutVehicles(index, v, size, [pos('A', { link: 102, offset: 500 }, 102), pos('B', { link: 102, offset: 500 }, 102)])
  assert.ok(Math.abs(vert[0].y - vert[1].y) < 1e-9 && Math.abs(vert[0].x - vert[1].x) >= 8)
  // 멀리서 보면(1m = 2px) 펼치지 않고 레일 위 실제 자리 그대로
  const far = layoutVehicles(index, { left: -500, top: 2500, scale: 0.002 }, size, [pos('A', { link: 101, offset: 500 }, 101), pos('B', { link: 101, offset: 500 }, 101)])
  assert.ok(far.every((o) => o.stacked === 2 && o.x === o.railX && o.y === o.railY))
})

// ── 3.5단계: 결정성 · 차량 ID 충돌 · 반복 탐색 · 긴 재생 ─────────
check('결정성: 같은 입력이면 순서를 섞어도 타임라인 · 모든 시각의 위치가 같다', () => {
  const events: PositionEvent[] = []
  for (let v = 0; v < 30; v++) {
    for (let k = 0; k < 40; k++) events.push(ev(`V${v}`, k * 700 + v, status([1, 2, 4, 5][(v + k) % 4], [2, 4, 5, 1][(v + k) % 4], 300 + (k % 5) * 100)))
    events.push(ev(`V${v}`, 5000, { k: 'go', from: 1, to: 2, stop: 2 }, 'SIDEA'), ev(`V${v}`, 5010, { k: 'go', from: 1, to: 2, stop: 2 }, 'SIDEB'))
  }
  const shuffled = [...events].sort((a, b) => ((a.seq * 7919) % 101) - ((b.seq * 7919) % 101))
  const a = buildTimelines(index, sortAndDedupe(events).events)
  const b = buildTimelines(index, sortAndDedupe(shuffled).events)
  assert.deepEqual([...b.timelines.keys()].sort(), [...a.timelines.keys()].sort())
  for (const id of a.timelines.keys()) assert.deepEqual(b.timelines.get(id)!.anchors, a.timelines.get(id)!.anchors)
  for (let t = 0; t < 30_000; t += 333) {
    const pa = positionsAt(index, a.timelines.values(), T0 + t).sort((x, y) => x.vehicleId.localeCompare(y.vehicleId))
    const pb = positionsAt(index, b.timelines.values(), T0 + t).sort((x, y) => x.vehicleId.localeCompare(y.vehicleId))
    assert.deepEqual(pb, pa)
  }
})

check('차량 ID 충돌: 비슷한 ID(자릿수 · 대소문자 · 5자리)는 서로 다른 차량이고, 같은 시각 같은 명령도 차량별로 남는다', () => {
  const ids = ['OHT-0001', 'OHT-1', 'oht-0001', 'OHT-00010', 'OHT-10000', 'OHT-0010']
  const events = ids.flatMap((id, i) => [
    ev(id, 0, status([1, 2, 4, 5][i % 4], [2, 4, 5, 1][i % 4], 500)),
    ev(id, 100, { k: 'go', from: 1, to: 2, stop: 2 }, 'SIDEA'),
    ev(id, 110, { k: 'go', from: 1, to: 2, stop: 2 }, 'SIDEB'),
  ])
  const { events: deduped, duplicates } = sortAndDedupe(events)
  assert.equal(duplicates, ids.length) // 차량마다 SIDEA · SIDEB 한 쌍만 합쳐짐
  const { timelines } = buildTimelines(index, deduped)
  assert.deepEqual([...timelines.keys()].sort(), [...ids].sort())
  for (const [i, id] of ids.entries()) assert.deepEqual(timelines.get(id)!.anchors[0].place, { link: [101, 102, 105, 106][i % 4], offset: map.links.find((l) => l.id === [101, 102, 105, 106][i % 4])!.length - 500 })
})

check('반복 탐색: 임의 순서로 여러 번 이동해도 같은 시각은 같은 위치(상태를 남기지 않음)', () => {
  const tl = timelineOf([ev('V1', 0, through(101, 1, 2)), ev('V1', 10_000, through(102, 2, 4)), ev('V1', 20_000, through(105, 4, 5)), ev('V1', 40_000, through(106, 5, 1))]).tl
  const times = Array.from({ length: 200 }, (_, k) => T0 + ((k * 7907) % 45_000))
  const first = times.map((t) => positionAt(index, tl, t))
  const again = [...times].reverse().map((t) => positionAt(index, tl, t)).reverse()
  assert.deepEqual(again, first)
})

check('긴 재생: 24시간 구간을 10배속 · 불규칙 프레임으로 재생해도 시각이 줄지 않고 끝에서 멈춘다', () => {
  const day = 24 * 3600_000
  const c = new PlaybackClock(0, day)
  c.setSpeed(10, 0)
  c.play(0)
  let now = 0
  let last = 0
  let k = 0
  while (c.playing) {
    now += 5 + (k++ % 37)
    const t = c.tick(now)
    assert.ok(t >= last)
    last = t
  }
  assert.equal(c.time, day)
  assert.ok(Math.abs(now * 10 - day) <= 37 * 10)
})

// ── 11. 성능 ─────────────────────────────────────────
for (const N of [1000, 2000]) check(`성능: 차량 ${N.toLocaleString()}대 × 10분(0.5초마다 관측) 타임라인 만들기 · 프레임당 위치 계산 · 화면 배치`, () => {
  const loop = [1, 2, 4, 5]
  const events: PositionEvent[] = []
  for (let v = 0; v < N; v++) {
    const id = `V${v}`
    for (let k = 0; k < 1200; k++) {
      const i = (v + k) % 4
      const from = loop[i]
      const to = loop[(i + 1) % 4]
      events.push(ev(id, k * 500, status(from, to, 500)))
    }
  }
  const t0 = performance.now()
  const { events: sorted } = sortAndDedupe(events)
  const { timelines } = buildTimelines(index, sorted)
  const buildMs = performance.now() - t0
  const list = [...timelines.values()]
  const f0 = performance.now()
  let n = 0
  for (let k = 0; k < 100; k++) n = positionsAt(index, list, T0 + 1000 + k * 3001).length
  const frameMs = (performance.now() - f0) / 100
  const positions = positionsAt(index, list, T0 + 7777)
  const l0 = performance.now()
  for (let k = 0; k < 50; k++) layoutVehicles(index, { left: -500, top: 2500, scale: 0.1 }, { width: 1200, height: 800 }, positions)
  const layoutMs = (performance.now() - l0) / 50
  console.log(`   이벤트 ${events.length.toLocaleString()} · 만들기 ${Math.round(buildMs)} ms · 프레임당 위치 ${frameMs.toFixed(2)} ms · 화면 배치 ${layoutMs.toFixed(2)} ms(차량 ${n})`)
  assert.equal(n, N)
  assert.ok(frameMs + layoutMs < 16, '위치 계산 + 배치가 한 프레임(16ms) 안')
})

console.log(`\n${passed}개 통과`)
