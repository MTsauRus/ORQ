// DSH-531 3D 견학 클린룸 꾸밈의 자리 계산(fabLayout.ts — 계산만, 화면 없이). 실행: npm run test:map
// 1) 천장 격자 맞춤 2) 기둥 격자 · 막힌 자리 피하기 3) 장비 모양(id · 그룹 → 같은 결과) 4) 장비 앞 방향 · 포트 자리
// 5) 레일 걸이 · 이음 자리 6) 노광 구역 고르기. 입력은 모두 지어낸 값이다(맵 원문 없음)
import assert from 'node:assert/strict'

import {
  Occupancy,
  SPOT_HANGER,
  SPOT_JOINT,
  SPOT_STRIDE,
  chunkGrid,
  chunkIndex,
  clearRuns,
  columnSpots,
  fillerSpots,
  freeSpan,
  gridLines,
  hash2,
  hashId,
  lithoZones,
  mergeRects,
  railSpots,
  rectDist2,
  rowCoord,
  rowPoint,
  snapGrid,
  sphereInRange,
  toolFront,
  toolRows,
  toolVariant,
  wallFixtures,
  type Rect,
} from '../src/map/tour/fabLayout.ts'

let passed = 0
function check(name: string, fn: () => void) {
  fn()
  passed++
  console.log(`ok - ${name}`)
}

const near = (a: number, b: number, eps = 1e-9) => Math.abs(a - b) <= eps

check('천장 격자: 범위를 가운데 그대로 2.4 m 배수로 넓힌다', () => {
  const { rect, nx, nz } = snapGrid({ minX: -10, maxX: 13, minZ: 0, maxZ: 4.8 }, 2.4)
  assert.equal(nx, 10)
  assert.equal(nz, 2)
  assert.ok(near(rect.maxX - rect.minX, 24) && near(rect.maxZ - rect.minZ, 4.8))
  assert.ok(near((rect.minX + rect.maxX) / 2, 1.5) && near(rect.minZ, 0))
  assert.ok(rect.minX <= -10 && rect.maxX >= 13)
})

check('기둥 줄: 양 끝에서 같은 거리, 간격 일정', () => {
  const lines = gridLines(0, 100, 15)
  assert.equal(lines.length, 6)
  assert.ok(near(lines[0], 100 - lines[5]))
  for (let i = 1; i < lines.length; i++) assert.ok(near(lines[i] - lines[i - 1], 15))
  assert.ok(lines[0] >= 7.5)
  assert.deepEqual(gridLines(0, 10, 15), [])
})

check('기둥 자리: 빈 곳은 격자 그대로, 막힌 곳은 가까운 빈 자리로, 다 막히면 뺀다', () => {
  const room: Rect = { minX: 0, maxX: 60, minZ: 0, maxZ: 24 }
  const free = columnSpots(room, 15, 12, () => false)
  assert.deepEqual(free, [7.5, 6, 22.5, 6, 37.5, 6, 52.5, 6, 7.5, 18, 22.5, 18, 37.5, 18, 52.5, 18])
  // x 21 ~ 24 띠(레일)가 막혀 있으면 그 줄 기둥만 옆으로
  const strip = columnSpots(room, 15, 12, (x) => x >= 21 && x <= 24)
  assert.equal(strip.length, free.length)
  assert.deepEqual([strip[2], strip[3]], [25.5, 6])
  for (let i = 0; i < strip.length; i += 2) assert.ok(!(strip[i] >= 21 && strip[i] <= 24))
  assert.deepEqual(columnSpots(room, 15, 12, () => true), [])
  // 같은 입력 → 같은 결과
  assert.deepEqual(columnSpots(room, 15, 12, (x) => x >= 21 && x <= 24), strip)
})

check('점유 표: 표시한 칸 주변만 막힘', () => {
  const occ = new Occupancy({ minX: 0, maxX: 20, minZ: 0, maxZ: 10 }, 0.5)
  occ.markPoint(5.2, 5.2)
  occ.markRect({ minX: 10, maxX: 12, minZ: 2, maxZ: 3 })
  assert.ok(occ.blocked(5.1, 5.1))
  assert.ok(!occ.blocked(7, 5.2))
  assert.ok(occ.blocked(7, 5.2, 2))
  assert.ok(occ.blocked(11, 2.5) && !occ.blocked(11, 4))
  assert.ok(!occ.blocked(-50, -50, 1))
})

check('장비 모양: id · 그룹으로 정해지고 종류를 가린다', () => {
  assert.deepEqual(toolVariant('ETCH0101', 'Etch_FE_1'), toolVariant('ETCH0101', 'Etch_FE_1'))
  assert.equal(toolVariant('STK01', 'STOCKER').kind, 'stocker')
  assert.equal(toolVariant('LITH0102', 'Litho_FE_3').kind, 'litho')
  assert.equal(toolVariant('ETCH0101', 'Etch_FE_1').kind, 'process')
  // 같은 그룹은 같은 몸체 색 · 표지판 색
  const a = toolVariant('ETCH0101', 'Etch_FE_1')
  const b = toolVariant('ETCH0177', 'Etch_FE_1')
  assert.equal(a.shade, b.shade)
  assert.equal(a.accent, b.accent)
  // 여러 대를 보면 값이 범위 안에서 고루 나오고 표시등은 초록이 가장 많다
  const lights = [0, 0, 0]
  const trims = new Set<number>()
  for (let i = 0; i < 400; i++) {
    const v = toolVariant(`TOOL${String(i).padStart(4, '0')}`, `Group_${i % 9}`)
    assert.ok(v.shade >= 0 && v.shade < 5 && v.accent >= 0 && v.accent < 4 && v.trim >= 0 && v.trim < 5)
    lights[v.light]++
    trims.add(v.trim)
  }
  assert.ok(lights[0] > lights[1] && lights[1] > lights[2] && lights[2] > 0, `표시등 ${lights}`)
  assert.equal(trims.size, 5)
  assert.notEqual(hashId('A1'), hashId('A2'))
})

check('장비 앞: 포트가 있는 쪽, 포트 자리는 옆 방향 순서', () => {
  // 포트가 −X 쪽 3.3 m, Z 로 늘어섬
  const f = toolFront(10, 20, 1.25, 3, [
    { x: 6.7, z: 22 },
    { x: 6.7, z: 19 },
    { x: 6.7, z: 21 },
  ])!
  assert.deepEqual([f.ux, f.uz], [-1, 0])
  assert.ok(near(f.portDist, 3.3) && f.half === 1.25 && f.halfLat === 3)
  // 옆 방향 = (−uz, ux) = (0, −1) → z 가 큰 포트가 작은 값
  assert.ok(near(f.lats[0], -2) && near(f.lats[1], -1) && near(f.lats[2], 1))
  // 포트가 +Z 쪽
  const g = toolFront(0, 0, 1, 2, [{ x: 0.5, z: 4 }])!
  assert.deepEqual([g.ux, g.uz], [0, 1])
  assert.ok(g.half === 2 && g.halfLat === 1 && near(g.lats[0], -0.5))
  assert.equal(toolFront(0, 0, 1, 1, []), null)
})

check('레일 걸이 · 이음: 같은 길이 토막의 시작에 이음, 가운데에 걸이', () => {
  // 직선 12 m(+X), 높이 3.6 → 3 m 마다
  const out: number[] = []
  railSpots([0, 3.6, 0, 12, 3.6, 0], [0, 12], 3, out)
  const spots = []
  for (let i = 0; i < out.length; i += SPOT_STRIDE) spots.push(out.slice(i, i + SPOT_STRIDE))
  const hangers = spots.filter((s) => s[5] === SPOT_HANGER)
  const joints = spots.filter((s) => s[5] === SPOT_JOINT)
  assert.deepEqual(hangers.map((s) => s[0]), [1.5, 4.5, 7.5, 10.5])
  assert.deepEqual(joints.map((s) => s[0]), [0, 3, 6, 9])
  for (const s of spots) assert.deepEqual(s.slice(1, 5), [3.6, 0, 1, 0])
  // 꺾인 경로(+X 4 m → +Z 4 m) · 경사: 자리는 경로 위, 방향은 그 구간
  const bent: number[] = []
  railSpots([0, 3.6, 0, 4, 3.6, 0, 4, 4, 4], [0, 4, 8], 4, bent)
  assert.equal(bent.length, 4 * SPOT_STRIDE)
  assert.deepEqual(bent.slice(SPOT_STRIDE, SPOT_STRIDE * 2), [2, 3.6, 0, 1, 0, SPOT_HANGER])
  assert.deepEqual(bent.slice(SPOT_STRIDE * 3, SPOT_STRIDE * 4), [4, 3.8, 2, 0, 1, SPOT_HANGER])
  // 아주 짧은 경로는 이음만, 길이 0 은 아무것도 없음
  const tiny: number[] = []
  railSpots([0, 0, 0, 0.5, 0, 0], [0, 0.5], 3, tiny)
  assert.deepEqual(tiny, [0, 0, 0, 1, 0, SPOT_JOINT])
  const none: number[] = []
  railSpots([0, 0, 0, 0, 0, 0], [0, 0], 3, none)
  assert.equal(none.length, 0)
})

check('노광 구역: 노광 장비가 많은 베이만, 겹치는 베이는 한 구역', () => {
  const bays: Rect[] = [
    { minX: 0, maxX: 40, minZ: 0, maxZ: 100 },
    { minX: 30, maxX: 70, minZ: 0, maxZ: 100 },
    { minX: 100, maxX: 140, minZ: 0, maxZ: 100 },
    { minX: 200, maxX: 240, minZ: 0, maxZ: 100 },
  ]
  const tools = [
    ...[10, 20, 35, 50, 60].flatMap((x) => [20, 40, 60].map((z) => ({ x, z, litho: true }))),
    ...[110, 120, 130].flatMap((x) => [20, 40, 60].map((z) => ({ x, z, litho: x === 110 }))),
    { x: 210, z: 50, litho: true },
  ]
  // 베이 1 · 2 는 노광(겹쳐서 한 구역), 베이 3 은 1/3 만 노광, 베이 4 는 장비가 너무 적다
  assert.deepEqual(lithoZones(bays, tools), [{ minX: 0, maxX: 70, minZ: 0, maxZ: 100 }])
  assert.deepEqual(lithoZones(bays, tools.map((t) => ({ ...t, litho: false }))), [])
  assert.equal(mergeRects([bays[0], bays[2]]).length, 2)
})

check('사각형까지 거리', () => {
  const r: Rect = { minX: 0, maxX: 40, minZ: 0, maxZ: 40 }
  assert.equal(rectDist2(r, 10, 10), 0)
  assert.equal(rectDist2(r, -3, 44), 25)
})

check('장비 줄: 같은 쪽을 보는 나란한 장비끼리, 멀리 떨어지면 다른 줄 · 체이스 벽은 가장 깊은 뒷면 안쪽', () => {
  // −X 를 보는 장비 3대(x = 10, z = 0 · 4 · 8) + 같은 x 로 멀리(z = 40 · 44) + +X 를 보는 장비 2대(x = 20) + 혼자 선 장비
  const t = (x: number, z: number, ux: number, half = 1.25) => ({ x, z, ux, uz: 0, half, halfLat: 1.5 })
  const rows = toolRows([t(10, 0, -1), t(10, 8, -1), t(10.1, 4, -1, 1.05), t(10, 40, -1), t(10, 44, -1), t(20, 0, 1), t(20, 5, 1), t(60, 0, 1)])
  assert.equal(rows.length, 3)
  const a = rows.find((r) => r.ux === -1 && r.members.length === 3)!
  // 옆 방향 = (−uz, ux) = (0, −1) → z 가 큰 장비가 앞 순서
  assert.deepEqual(a.members, [1, 2, 0])
  assert.ok(near(a.lo, -9.5) && near(a.hi, 1.5))
  // 앞 방향 좌표 = −x. 가장 깊은 뒷면 = −10 − 1.25 = −11.25(x = 11.25), 벽은 0.4 안쪽(x = 10.85)
  assert.ok(near(a.wallU, -10.85))
  assert.deepEqual(rowPoint(-1, 0, a.wallU, 0).map((v) => +v.toFixed(2)), [10.85, 0])
  assert.deepEqual(rowCoord(-1, 0, 10.85, 3), [-10.85, -3])
  assert.ok(rows.some((r) => r.ux === -1 && r.members.length === 2 && r.members.includes(3)))
  const b = rows.find((r) => r.ux === 1)!
  assert.deepEqual(b.members, [5, 6])
  assert.ok(near(b.wallU, 20 - 1.25 + 0.4))
})

check('빈 구간: 막힌 곳을 뺀 구간만, 짧은 구간은 버린다', () => {
  const blocked = (s: number) => (s >= 4 && s <= 5) || s >= 9.5
  assert.deepEqual(clearRuns(0, 12, 0.5, blocked, 2), [[0, 3.5], [5.5, 9]])
  assert.deepEqual(clearRuns(0, 12, 0.5, blocked, 3.6), [])
  assert.deepEqual(clearRuns(0, 3, 0.5, () => false, 1), [[0, 3]])
  assert.deepEqual(clearRuns(0, 3, 0.5, () => true, 0), [])
})

check('빈 거리 · 채움 자리 · 벽 설비 자리', () => {
  // x = 5 부터 막힘 → +X 로 4.5 m, −X 로는 끝(8 m)까지
  const wall = (x: number) => x >= 5
  assert.equal(freeSpan(0, 0, 1, 0, 8, 0.5, wall), 4.5)
  assert.equal(freeSpan(0, 0, -1, 0, 8, 0.5, wall), 8)
  // 20 × 10 방, 벽에서 3 m 안쪽, 2.4 m 격자에서 x < 10 인 칸만
  const room: Rect = { minX: 0, maxX: 20, minZ: 0, maxZ: 10 }
  const spots = fillerSpots(room, 2.4, 3, (x) => x < 10)
  assert.equal(spots.length % 4, 0)
  assert.ok(spots.length > 0)
  for (let i = 0; i < spots.length; i += 4) {
    assert.ok(spots[i] >= 3 && spots[i] < 10 && spots[i + 1] >= 3 && spots[i + 1] <= 7)
    assert.ok(Number.isInteger(spots[i + 2]) && Number.isInteger(spots[i + 3]))
  }
  assert.deepEqual(fillerSpots(room, 2.4, 3, (x) => x < 10), spots)
  // 벽 설비: 벽 면 위, 안쪽을 보고, 모서리에서 띄움, 번호는 차례대로
  const fx = wallFixtures({ minX: 0, maxX: 40, minZ: 0, maxZ: 30 }, 7.2, 6)
  assert.equal(fx.length % 5, 0)
  for (let i = 0; i < fx.length; i += 5) {
    const [x, z, nx, nz, n] = fx.slice(i, i + 5)
    assert.equal(n, i / 5)
    assert.ok((x === 0 && nx === 1) || (x === 40 && nx === -1) || (z === 0 && nz === 1) || (z === 30 && nz === -1))
    if (nz !== 0) assert.ok(x >= 6 && x <= 34)
    else assert.ok(z >= 6 && z <= 24)
  }
  assert.equal(fx.length / 5, 3 + 3 + 2 + 2)
  // 격자 해시: 같은 입력 → 같은 값, 이웃 칸은 다른 값, 종류가 고루 나온다
  assert.equal(hash2(3, 7), hash2(3, 7))
  const kinds = new Set<number>()
  for (let i = 0; i < 12; i++) for (let j = 0; j < 12; j++) kinds.add(hash2(i, j) % 5)
  assert.equal(kinds.size, 5)
  assert.notEqual(hash2(1, 2), hash2(2, 1))
})

check('묶음(청크): 칸 번호 · 안개 밖 묶음은 그리지 않는다', () => {
  const room: Rect = { minX: -100, maxX: 140, minZ: 0, maxZ: 160 }
  assert.deepEqual(chunkGrid(room, 80), { nx: 3, nz: 2 })
  assert.equal(chunkIndex(room, 80, -100, 0), 0)
  assert.equal(chunkIndex(room, 80, -20.1, 79.9), 0)
  assert.equal(chunkIndex(room, 80, -19.9, 80.1), 4)
  assert.equal(chunkIndex(room, 80, 139, 159), 5)
  // 범위 밖은 가장자리 칸
  assert.equal(chunkIndex(room, 80, 500, -50), 2)
  // 모든 점은 한 칸에만 든다(칸 번호가 범위 안)
  for (let x = -100; x <= 140; x += 7) for (let z = 0; z <= 160; z += 7) assert.ok(chunkIndex(room, 80, x, z) >= 0 && chunkIndex(room, 80, x, z) < 6)
  // 안개 끝 160 m: 중심 200 m · 반지름 57 인 묶음은 걸치고, 반지름 30 이면 밖
  assert.equal(sphereInRange(200, 0, 0, 57, 0, 0, 0, 160), true)
  assert.equal(sphereInRange(200, 0, 0, 30, 0, 0, 0, 160), false)
  assert.equal(sphereInRange(0, 2.5, 0, 57, 0, 80, 0, 30), true)
  // 높이 올라가면(안개가 멀어져도) 거리는 3차원으로 잰다
  assert.equal(sphereInRange(100, 0, 100, 10, 0, 120, 0, 160), false)
})

console.log(`check-tour-fab: ${passed} passed`)
