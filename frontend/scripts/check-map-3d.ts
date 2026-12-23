// DSH-514 3D(2.5D) 좌표 · 차량 배치 검사 — 지어낸 맵(곡선 포함) · 지어낸 위치. 실행: npm run test:map
// 3D는 위치를 새로 계산하지 않는다: 같은 VehiclePosition → 2D와 같은 맵 좌표 · 같은 진행 방향 · 같은 근사 표시인지 본다.
import assert from 'node:assert/strict'

import { positionsAt } from '../src/map/position/estimator.ts'
import { displayLinkOf, resolvePlace, type VehiclePosition } from '../src/map/position/model.ts'
import type { PositionEvent } from '../src/map/position/normalize.ts'
import { buildTimelines } from '../src/map/position/timeline.ts'
import { layoutVehicles } from '../src/map/position/vehicleLayer.ts'
import { indexRailMap } from '../src/map/railMapIndex.ts'
import { parseRailMap } from '../src/map/validate.ts'
import { EQUIPMENT_HEIGHT_M, RAIL_HEIGHT_M, VEHICLE_DROP_M, frameFor, fromScene, headingOf, lod3dFor, placeVehicles3D, toScene } from '../src/map/view3d/frame3d.ts'
import { screenToMap, type Viewport } from '../src/map/viewport.ts'

let passed = 0
function check(name: string, fn: () => void) {
  fn()
  passed++
  console.log(`ok - ${name}`)
}

// 지어낸 맵: 1(0,0) → 2(4000,0) → 3(4000,3000, 곡선) → 4(0,3000) → 1
const NODES: [number, number, number][] = [
  [1, 0, 0],
  [2, 4000, 0],
  [3, 4000, 3000],
  [4, 0, 3000],
]
const LINKS: [number, number, number, boolean][] = [
  [101, 1, 2, false],
  [102, 2, 3, true],
  [103, 3, 4, false],
  [104, 4, 1, false],
]
const map = parseRailMap({
  schemaVersion: 1,
  unit: 'mm',
  source: { format: 'test', converter: 'test@1', fileName: 'test.xlsx', fileBytes: 1, modifiedAt: '2030-01-01T00:00:00Z', sha256: '0', loadedAt: '2030-01-01T00:00:00Z' },
  bounds: { minX: 0, minY: 0, maxX: 4000, maxY: 3000 },
  idRules: { node: 'test', link: 'test' },
  nodes: NODES.map(([id, x, y]) => ({ id, name: `n${id}`, x, y, zcu: null, zcuRole: 'none' })),
  links: LINKS.map(([id, from, to, curve]) => {
    const a = NODES.find((n) => n[0] === from)!
    const b = NODES.find((n) => n[0] === to)!
    return { id, name: `l${id}`, from, to, bay: 'B', length: Math.round(Math.hypot(b[1] - a[1], b[2] - a[2])), curve }
  }),
  bays: [{ id: 'B', kind: 'intrabay', neighbors: [], bounds: { minX: 0, minY: 0, maxX: 4000, maxY: 3000 } }],
  equipment: [],
  ports: [],
  zcus: [],
  vehicleTypes: [],
  assumptions: [],
  warnings: [],
})
const index = indexRailMap(map)
const frame = frameFor(map.bounds)

const pos = (vehicleId: string, place: VehiclePosition['place'], headingLink?: number, extra: Partial<VehiclePosition> = {}): VehiclePosition => ({
  vehicleId,
  kind: 'observed',
  place,
  at: 0,
  observedAt: 0,
  state: 'moving',
  headingLink,
  ...extra,
})

check('좌표 변환: 맵 중심이 원점, 맵 +x → 장면 +X, 맵 +y → 장면 −Z(위에서 보면 2D와 같은 방향), mm → m, 왕복 일치', () => {
  assert.deepEqual(frame, { cx: 2000, cy: 1500 })
  assert.deepEqual(toScene(frame, 2000, 1500), [0, RAIL_HEIGHT_M, -0])
  const [x, y, z] = toScene(frame, 4000, 3000, 0)
  assert.deepEqual([x, y, z], [2, 0, -1.5])
  for (const [mx, my] of [
    [0, 0],
    [1234.5, 2999],
    [-77, 10_000],
  ]) {
    const [sx, , sz] = toScene(frame, mx, my)
    const [bx, by] = fromScene(frame, sx, sz)
    assert.ok(Math.abs(bx - mx) < 1e-9 && Math.abs(by - my) < 1e-9)
  }
  assert.deepEqual(frameFor(null), { cx: 0, cy: 0 })
})

check('높이는 가정값: 레일 > 차량 몸체 > 바닥, 설비 높이 양수', () => {
  assert.ok(RAIL_HEIGHT_M > VEHICLE_DROP_M && VEHICLE_DROP_M > 0 && EQUIPMENT_HEIGHT_M > 0)
})

check('차량 자리 · 방향이 2D와 같다(같은 resolvePlace · 같은 진행 방향 링크), 곡선 링크 위는 둘 다 근사 표시', () => {
  const positions = [
    pos('V1', { link: 101, offset: 1000 }, 101),
    pos('V2', { link: 102, offset: 1500 }, 102),
    pos('V3', { node: 4 }, 104),
    pos('V4', { node: 3 }),
    pos('V5', { link: 103, offset: 4000 }, 103, { kind: 'estimated', state: 'waiting' }),
  ]
  const v3d = placeVehicles3D(index, frame, positions)
  const v: Viewport = { left: -500, top: 3500, scale: 0.2 }
  const v2d = layoutVehicles(index, v, { width: 2000, height: 2000 }, positions)
  assert.equal(v3d.length, 5)
  assert.equal(v2d.length, 5)
  for (const a of v3d) {
    const b = v2d.find((o) => o.position.vehicleId === a.position.vehicleId)!
    const pt = resolvePlace(index, a.position.place)!
    assert.equal(a.x, pt.x)
    assert.equal(a.y, pt.y)
    // 2D 레일 자리(펼치기 전)를 맵 좌표로 되돌리면 같은 점
    const [mx, my] = screenToMap(v, b.railX, b.railY)
    assert.ok(Math.abs(mx - a.x) < 1e-6 && Math.abs(my - a.y) < 1e-6, a.position.vehicleId)
    // 장면 좌표를 되돌려도 같은 점 · 몸체 높이는 레일 아래
    const [bx, by] = fromScene(frame, a.sx, a.sz)
    assert.ok(Math.abs(bx - a.x) < 1e-6 && Math.abs(by - a.y) < 1e-6)
    assert.equal(a.sy, RAIL_HEIGHT_M - VEHICLE_DROP_M)
    // 진행 방향: 2D 화면(hx, hy, y 아래 +) ↔ 3D yaw(cos, sin = 맵 방향)
    if (a.yaw === null) assert.ok(b.hx === 0 && b.hy === 0)
    else {
      assert.ok(Math.abs(Math.cos(a.yaw) - b.hx) < 1e-9 && Math.abs(Math.sin(a.yaw) + b.hy) < 1e-9, a.position.vehicleId)
      const h = headingOf(index, a.position)!
      assert.ok(Math.abs(Math.cos(a.yaw) - h[0]) < 1e-9 && Math.abs(Math.sin(a.yaw) - h[1]) < 1e-9)
    }
    assert.equal(a.geometryEstimated, b.geometryEstimated)
    assert.equal(a.kind, a.position.kind)
    assert.equal(a.state, a.position.state)
  }
  assert.equal(v3d.find((x) => x.position.vehicleId === 'V2')!.geometryEstimated, true)
  assert.equal(v3d.find((x) => x.position.vehicleId === 'V1')!.geometryEstimated, false)
  // DSH-524: 진행 방향을 모르는 V4(노드 3)도 그 노드로 들어오는 레일 방향으로 놓는다(2D 와 같은 값 — 위 반복에서 확인)
  const v4 = v3d.find((x) => x.position.vehicleId === 'V4')!
  const l4 = index.linkById.get(displayLinkOf(index, v4.position)!)!
  assert.equal(l4.to, 3)
  assert.notEqual(v4.yaw, null)
  // 레일이 하나도 없는 자리는 방향을 지어내지 않는다
  assert.equal(displayLinkOf(index, { place: { node: 999 } }), undefined)
  // +x로 가는 링크 101: yaw 0, +y로 가는 102: yaw π/2(장면에서는 −Z 쪽)
  assert.ok(Math.abs(v3d[0].yaw! - 0) < 1e-12)
  assert.ok(Math.abs(v3d[1].yaw! - Math.PI / 2) < 1e-12)
})

check('맵에 없는 자리(로그와 맵이 어긋남)는 2D처럼 그리지 않는다', () => {
  const positions = [pos('V1', { link: 999, offset: 10 }, 999), pos('V2', { node: 77 }), pos('V3', { node: 1 }, 101)]
  assert.deepEqual(
    placeVehicles3D(index, frame, positions).map((v) => v.position.vehicleId),
    ['V3'],
  )
})

check('같은 재생 시각 → 같은 위치 계산 결과를 2D · 3D가 같이 쓴다(3D는 위치를 다시 계산하지 않음)', () => {
  let seq = 0
  const ev = (t: number, body: Record<string, unknown>): PositionEvent => ({ ...(body as object), v: 'V1', t, src: 'SIDEA', seq: seq++ }) as PositionEvent
  const events = [
    ev(0, { k: 'status', cur: 1, next: 2, dest: 4, vel: 1000, remain: 4000 }),
    ev(4000, { k: 'through', link: 101, from: 1, to: 2 }),
    ev(9000, { k: 'through', link: 102, from: 2, to: 3 }),
  ]
  const { timelines } = buildTimelines(index, events)
  const list = [...timelines.values()]
  for (const t of [0, 1000, 2500, 4000, 6000, 8999]) {
    const p = positionsAt(index, list, t)
    const a = placeVehicles3D(index, frame, p)
    const b = placeVehicles3D(index, frame, positionsAt(index, list, t))
    assert.deepEqual(a, b)
    assert.equal(a[0].position.at, t)
    const pt = resolvePlace(index, p[0].place)!
    assert.deepEqual([a[0].x, a[0].y], [pt.x, pt.y])
  }
  // 두 관측 사이(추정)는 추정으로 남는다
  assert.equal(placeVehicles3D(index, frame, positionsAt(index, list, 6000))[0].kind, 'estimated')
})

check('표시 단계: 멀어질수록 노드 · 포트 · 설비를 숨기고 차량 표시 배율은 1 ~ 40 사이에서 커진다', () => {
  const near = lod3dFor(20)
  const far = lod3dFor(5000)
  assert.ok(near.nodes && near.ports && near.equipment && near.vehicleScale === 1)
  assert.ok(!far.nodes && !far.ports && !far.equipment && far.vehicleScale === 40)
  let prev = 0
  for (const d of [1, 50, 100, 300, 1000, 3000]) {
    const s = lod3dFor(d).vehicleScale
    assert.ok(s >= prev)
    prev = s
  }
})

check('성능(합성): 지어낸 차량 2,000대 3D 배치(자리 · 방향 · 근사 여부) 한 번이 한 프레임 예산보다 충분히 작다', () => {
  const links = [101, 102, 103, 104]
  const positions = Array.from({ length: 2000 }, (_, i) => pos(`V${i}`, { link: links[i % 4], offset: (i * 7) % 3000 }, links[i % 4], { kind: i % 3 ? 'estimated' : 'observed' }))
  for (let k = 0; k < 20; k++) placeVehicles3D(index, frame, positions)
  const t0 = performance.now()
  for (let k = 0; k < 100; k++) assert.equal(placeVehicles3D(index, frame, positions).length, 2000)
  const ms = (performance.now() - t0) / 100
  console.log(`   2,000대 배치 ${ms.toFixed(3)} ms/회(Node, 합성)`)
  assert.ok(ms < 4)
})

console.log(`\n${passed}개 통과`)
