// DSH-514 2D 레일 맵 로직 검사(지어낸 계약 맵). 좌표 변환 · 확대/이동 · 전체/베이 맞춤 · 컬링 · 선택 · LOD · 차량 자리 계산.
// Canvas 그리기 자체는 브라우저에서 확인하고, 여기서는 그리기가 쓰는 계산이 맞는지만 본다. 실행: npm run test:map
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'

import { resolvePlace } from '../src/map/position/model.ts'
import { VEHICLE_STATE_STYLE } from '../src/map/position/style.ts'
import { HOVER_RELEASE_PX, hoverTarget, zoomedPastFit, type VehicleOnScreen } from '../src/map/position/vehicleLayer.ts'
import { GLYPH, ID_LABEL_MIN_PX_PER_M, SELECTED_SCALE, chooseIdLabels, ohtGlyph, showStackBadges, showVehicleId } from '../src/map/position/vehicleGlyph.ts'
import { indexRailMap } from '../src/map/railMapIndex.ts'
import { LOD_THRESHOLDS, buildScene, hitTest, lodFor } from '../src/map/scene.ts'
import { parseRailMap } from '../src/map/validate.ts'
import {
  MAX_SCALE,
  fitBounds,
  mapToScreen,
  panBy,
  pxPerMeter,
  resizeKeepCenter,
  screenToMap,
  visibleBounds,
  zoomAt,
  type Viewport,
} from '../src/map/viewport.ts'

const CONTRACT = new URL('../../backend/src/test/resources/map/rail-map-contract.json', import.meta.url)
const map = parseRailMap(JSON.parse(readFileSync(CONTRACT, 'utf8')))
const index = indexRailMap(map)
const scene = buildScene(index)
const SIZE = { width: 800, height: 600 }
const close = (a: number, b: number, eps = 1e-6) => Math.abs(a - b) <= eps * Math.max(1, Math.abs(a), Math.abs(b))
let passed = 0

function check(name: string, fn: () => void) {
  fn()
  passed++
  console.log(`ok - ${name}`)
}

/** 1m가 px px인 축척으로 맵 점 (x, y)를 화면 가운데에 둔 뷰. */
function centeredAt(x: number, y: number, pxPerM: number): Viewport {
  const scale = pxPerM / 1000
  return { scale, left: x - SIZE.width / 2 / scale, top: y + SIZE.height / 2 / scale }
}

check('맵 ↔ 화면 변환은 서로 역이고, Y는 위쪽이 +', () => {
  const v = fitBounds(map.bounds!, SIZE)
  for (const n of map.nodes) {
    const [sx, sy] = mapToScreen(v, n.x, n.y)
    const [mx, my] = screenToMap(v, sx, sy)
    assert.ok(close(mx, n.x) && close(my, n.y), `node ${n.id}`)
  }
  const [, yLow] = mapToScreen(v, 0, 0)
  const [, yHigh] = mapToScreen(v, 0, 4000)
  assert.ok(yHigh < yLow, '맵 y가 큰 쪽이 화면 위')
})

check('전체 보기: 경계가 화면 안에 들어오고 가운데에 오며 X · Y 축척이 같다(비율 유지)', () => {
  const b = map.bounds!
  const v = fitBounds(b, SIZE, 24)
  const [x0, y0] = mapToScreen(v, b.minX, b.maxY)
  const [x1, y1] = mapToScreen(v, b.maxX, b.minY)
  assert.ok(x0 >= 23.999 && y0 >= 23.999 && x1 <= SIZE.width - 23.999 && y1 <= SIZE.height - 23.999)
  assert.ok(close((x0 + x1) / 2, SIZE.width / 2) && close((y0 + y1) / 2, SIZE.height / 2))
  // 3000 × 5000 mm 맵 → 높이가 꽉 찬다. 화면 가로 · 세로 비 = 맵 가로 · 세로 비
  assert.ok(close((x1 - x0) / (y1 - y0), (b.maxX - b.minX) / (b.maxY - b.minY)))
  assert.ok(close(y1 - y0, SIZE.height - 48))
})

check('확대 · 축소: 커서 아래 맵 점이 그대로이고, 확대 후 원래 배율로 돌아오면 원래 뷰', () => {
  const v0 = fitBounds(map.bounds!, SIZE)
  const [mx, my] = screenToMap(v0, 123, 456)
  const v1 = zoomAt(v0, 123, 456, 3.7)
  const [ax, ay] = screenToMap(v1, 123, 456)
  assert.ok(close(ax, mx) && close(ay, my))
  assert.ok(close(v1.scale, v0.scale * 3.7))
  const v2 = zoomAt(v1, 123, 456, 1 / 3.7)
  assert.ok(close(v2.scale, v0.scale) && close(v2.left, v0.left) && close(v2.top, v0.top))
  assert.equal(zoomAt(v0, 0, 0, 1e12).scale, MAX_SCALE)
})

check('끌기 이동: 맵 점이 끈 만큼 화면에서 움직이고 축척은 그대로', () => {
  const v0 = fitBounds(map.bounds!, SIZE)
  const before = mapToScreen(v0, 1500, 2000)
  const v1 = panBy(v0, 37, -12)
  const after = mapToScreen(v1, 1500, 2000)
  assert.ok(close(after[0] - before[0], 37) && close(after[1] - before[1], -12))
  assert.equal(v1.scale, v0.scale)
})

check('화면 크기 변경: 가운데 맵 점과 축척 유지', () => {
  const v0 = fitBounds(map.bounds!, SIZE)
  const c0 = screenToMap(v0, SIZE.width / 2, SIZE.height / 2)
  const to = { width: 390, height: 500 }
  const v1 = resizeKeepCenter(v0, SIZE, to)
  const c1 = screenToMap(v1, to.width / 2, to.height / 2)
  assert.ok(close(c0[0], c1[0]) && close(c0[1], c1[1]) && v1.scale === v0.scale)
})

check('전체 보기 범위는 설비 상자까지 포함한다(설비 기준점만 담은 map.bounds보다 넓다)', () => {
  // EQ1: 가운데 (1500, -1000), 1000 × 800 → 아래 끝 -1400
  assert.deepEqual(scene.extent, { minX: 0, minY: -1400, maxX: 3000, maxY: 4000 })
  const v = fitBounds(scene.extent!, SIZE, 24)
  const [, yBottom] = mapToScreen(v, 1500, -1400)
  assert.ok(yBottom <= SIZE.height - 23.999)
})

check('모든 노드 · 링크 · 포트 · 설비가 공간 격자에 들어가고, 화면 밖 객체는 걸러진다', () => {
  const all = { minX: -1e9, minY: -1e9, maxX: 1e9, maxY: 1e9 }
  assert.equal(scene.linkGrid.query(all).length, map.links.length)
  assert.equal(scene.nodeGrid.query(all).length, map.nodes.length)
  assert.equal(scene.portGrid.query(all).length, map.ports.length)
  assert.equal(scene.equipmentGrid.query(all).length, map.equipment.length)
  // 멀리 떨어진 곳을 보면 아무것도 없다
  assert.equal(scene.linkGrid.query({ minX: 1e7, minY: 1e7, maxX: 1e7 + 10, maxY: 1e7 + 10 }).length, 0)
  // 화면에 보이는 범위의 후보에는 실제로 그 범위에 걸치는 링크가 모두 들어 있다
  const v = centeredAt(0, 0, 200)
  const vis = visibleBounds(v, SIZE)
  const got = new Set(scene.linkGrid.query(vis))
  map.links.forEach((l, i) => {
    const a = index.nodeById.get(l.from)!
    const b = index.nodeById.get(l.to)!
    const crosses = Math.max(a.x, b.x) >= vis.minX && Math.min(a.x, b.x) <= vis.maxX && Math.max(a.y, b.y) >= vis.minY && Math.min(a.y, b.y) <= vis.maxY
    if (crosses) assert.ok(got.has(i), `link ${l.id}`)
  })
})

check('LOD: 확대할수록 설비 → 노드 → 포트 → 이름 순서로 켜진다', () => {
  const at = (p: number) => lodFor(centeredAt(0, 0, p))
  assert.deepEqual(
    [at(3), at(LOD_THRESHOLDS.equipment), at(LOD_THRESHOLDS.nodes), at(LOD_THRESHOLDS.ports), at(LOD_THRESHOLDS.labels)].map((l) => [
      l.equipment,
      l.nodes,
      l.ports,
      l.labels,
    ]),
    [
      [false, false, false, false],
      [true, false, false, false],
      [true, true, false, false],
      [true, true, true, false],
      [true, true, true, true],
    ],
  )
  assert.ok(close(pxPerMeter(centeredAt(0, 0, 42)), 42))
})

check('선택: 노드가 안 보이는 축척에서는 가까운 링크, 보이면 노드, 포트가 보이면 포트', () => {
  // 링크 A→B(y=0) 가운데(1500, 0) 근처. 전체 보기(노드 안 보임)에서는 링크
  const far = fitBounds(map.bounds!, SIZE)
  const [sx, sy] = mapToScreen(far, 1400, 0)
  assert.deepEqual(hitTest(scene, far, sx, sy + 3), { kind: 'link', id: 300001 })
  // 노드 A(0,0) 바로 옆, 노드가 보이는 축척
  const near = centeredAt(0, 0, 40)
  const [nx, ny] = mapToScreen(near, 0, 0)
  assert.deepEqual(hitTest(scene, near, nx + 3, ny), { kind: 'node', id: 1 })
  // 포트 P1(1000, 0), 포트가 보이는 축척
  const portView = centeredAt(1000, 0, 80)
  const [px, py] = mapToScreen(portView, 1000, 0)
  assert.deepEqual(hitTest(scene, portView, px, py + 2), { kind: 'port', id: 'P1' })
  // 설비 EQ1(1500, -1000, 1000 × 800) 안쪽, 설비가 보이는 축척
  const eqView = centeredAt(1500, -1000, 20)
  const [ex, ey] = mapToScreen(eqView, 1700, -900)
  assert.deepEqual(hitTest(scene, eqView, ex, ey), { kind: 'equipment', id: 'EQ1' })
  // 아무것도 없는 곳
  const empty = centeredAt(600, 3000, 40)
  const [ox, oy] = mapToScreen(empty, 600, 3000)
  assert.equal(hitTest(scene, empty, ox, oy), null)
})

check('곡선 링크도 양 끝을 잇는 직선으로 선택된다(형상을 지어내지 않음)', () => {
  // r_BC(B(3000,0) → C(3000,4000), 곡선) 위 (3000, 3000) — 포트 P3(3000, 2000)에서 떨어진 곳
  const v = fitBounds(map.bounds!, SIZE)
  const [sx, sy] = mapToScreen(v, 3000, 3000)
  assert.deepEqual(hitTest(scene, v, sx + 2, sy), { kind: 'link', id: 300002 })
})

check('베이 선택: 베이 경계에 맞춘 뷰에 그 베이 링크가 모두 보인다', () => {
  for (const bay of map.bays) {
    if (!bay.bounds) continue
    const v = fitBounds(bay.bounds, SIZE, 48)
    const vis = visibleBounds(v, SIZE)
    for (const l of map.links.filter((x) => x.bay === bay.id)) {
      for (const n of [index.nodeById.get(l.from)!, index.nodeById.get(l.to)!]) {
        assert.ok(n.x >= vis.minX && n.x <= vis.maxX && n.y >= vis.minY && n.y <= vis.maxY, `${bay.id} ${l.id}`)
      }
    }
  }
  assert.equal(scene.bayOrder.get('BAY2'), 1)
  assert.equal(scene.linkBay[map.links.findIndex((l) => l.id === 300003)], 1)
})

check('차량 자리 → 좌표: 노드 · 링크 위 offset, 곡선은 좌표 추정, 맵에 없는 번호는 그리지 않음', () => {
  assert.deepEqual(resolvePlace(index, { node: 3 }), { x: 3000, y: 4000, geometryEstimated: false })
  assert.deepEqual(resolvePlace(index, { link: 300001, offset: 750 }), { x: 750, y: 0, geometryEstimated: false })
  assert.deepEqual(resolvePlace(index, { link: 300002, offset: 1000 }), { x: 3000, y: 1000, geometryEstimated: true })
  assert.equal(resolvePlace(index, { node: 999 }), null)
  assert.equal(resolvePlace(index, { link: 1, offset: 0 }), null)
})


// ---- DSH-524 전체 관제 개편: 운행 상태 색 · OHT 모양 · 번호 표시 ----

check('운행 상태 색(DSH-524): 주행 초록 · 정지 회색 · 구간 대기 노랑, 무수신 · 근거 없음은 정지와 다른 색 + 속 비움', () => {
  const s = VEHICLE_STATE_STYLE
  assert.equal(s.moving.color, '#3a9b67')
  assert.equal(s.stopped.color, '#7c8594')
  assert.equal(s.waiting.color, '#dba043')
  assert.notEqual(s.offline.color, s.stopped.color)
  assert.ok(s.offline.hollow && s.unknown.hollow)
  assert.ok(!s.moving.hollow && !s.stopped.hollow && !s.waiting.hollow)
  // 다섯 상태 색이 서로 다르다(표 · 지도에서 색만으로도 구분)
  assert.equal(new Set(Object.values(s).map((x) => x.color)).size, Object.keys(s).length)
})

check('OHT 모양: 진행 방향으로 긴 차체 + 앞 띠, 방향을 모르면 가로로 놓고 앞 띠 없음, 고른 차량은 크게', () => {
  const dist = (p: number[], i: number, j: number) => Math.hypot(p[i * 2] - p[j * 2], p[i * 2 + 1] - p[j * 2 + 1])
  // 오른쪽(+x)으로 가는 차량: 차체 길이(진행 방향) = GLYPH.length, 폭 = GLYPH.width
  const g = ohtGlyph(100, 50, 1, 0)
  assert.ok(g.oriented)
  assert.equal(g.body.length, 8)
  assert.ok(close(dist(g.body, 1, 2), GLYPH.length) && close(dist(g.body, 0, 1), GLYPH.width))
  // 앞 띠는 진행 방향 끝(x 가 큰 쪽)에 있다
  const frontXs = [0, 2, 4, 6].map((i) => g.front[i])
  assert.ok(Math.min(...frontXs) >= 100 + GLYPH.length / 2 - GLYPH.front - 1e-9 && close(Math.max(...frontXs), 100 + GLYPH.length / 2))
  // 위(화면 -y)로 가는 차량은 세로로 길다
  const up = ohtGlyph(0, 0, 0, -1)
  const ys = [1, 3, 5, 7].map((i) => up.body[i])
  assert.ok(close(Math.max(...ys) - Math.min(...ys), GLYPH.length))
  assert.ok(Math.min(...[1, 3, 5, 7].map((i) => up.front[i])) < -GLYPH.length / 2 + GLYPH.front + 1e-9)
  // 방향 모름: 앞 띠를 지어내지 않는다
  const none = ohtGlyph(0, 0, 0, 0)
  assert.equal(none.oriented, false)
  assert.deepEqual(none.front, [])
  // 고른 차량
  const sel = ohtGlyph(0, 0, 1, 0, true)
  assert.ok(close(dist(sel.body, 1, 2), GLYPH.length * SELECTED_SCALE))
})

check('번호 표시: 끔은 고른 차량만 · 켬은 늘 · zoom(맵 정보)은 확대했을 때만, 겹침 대수 숫자는 맵 정보 화면에만', () => {
  assert.equal(showVehicleId('off', false, 100), false)
  assert.equal(showVehicleId('off', true, 1), true)
  assert.equal(showVehicleId('on', false, 0.1), true)
  assert.equal(showVehicleId('zoom', false, ID_LABEL_MIN_PX_PER_M - 1), false)
  assert.equal(showVehicleId('zoom', false, ID_LABEL_MIN_PX_PER_M), true)
  assert.deepEqual([showStackBadges('off'), showStackBadges('on'), showStackBadges('zoom')], [false, false, true])
})

check('3D 번호 이름표: 화면 안 · 카메라 앞만, 가까운 순으로 최대 개수, 같은 깊이는 ID 순', () => {
  const c = [
    { id: 'OHT-3', nx: 0, ny: 0, depth: 0.5 },
    { id: 'OHT-1', nx: 0.2, ny: 0.1, depth: 0.2 },
    { id: 'OHT-2', nx: -0.2, ny: 0, depth: 0.2 },
    { id: 'OHT-4', nx: 1.5, ny: 0, depth: 0.1 }, // 화면 밖
    { id: 'OHT-5', nx: 0, ny: 0, depth: 1.2 }, // 카메라 뒤
  ]
  assert.deepEqual(chooseIdLabels(c, 10).map((x) => x.id), ['OHT-1', 'OHT-2', 'OHT-3'])
  assert.deepEqual(chooseIdLabels(c, 2).map((x) => x.id), ['OHT-1', 'OHT-2'])
  assert.deepEqual(chooseIdLabels(c, 0), [])
})

check('마우스를 올린 차량 따라가기: 전체 보기보다 확대했을 때만, 따라가는 차량은 마우스 근처면 유지(다른 차량이 스쳐도), 벗어나면 그 자리 차량 · 없음', () => {
  const at = (id: string, x: number, y: number) =>
    ({ position: { vehicleId: id } as VehicleOnScreen['position'], x, y, railX: x, railY: y, hx: 1, hy: 0, geometryEstimated: false, stacked: 1 }) as VehicleOnScreen
  const layout = [at('OHT-1', 100, 100), at('OHT-2', 108, 100), at('OHT-3', 300, 300)]
  // 전체 보기(확대 안 함)에서는 따라가지 않는다
  assert.equal(hoverTarget(layout, 100, 100, false, null), null)
  assert.equal(hoverTarget(layout, 100, 100, true, null), 'OHT-1')
  // 따라가는 OHT-1 근처면 더 가까운 OHT-2 가 있어도 그대로
  assert.equal(hoverTarget(layout, 107, 100, true, 'OHT-1'), 'OHT-1')
  // 벗어나면 그 자리 차량 · 아무것도 없으면 null
  assert.ok(Math.hypot(302 - 100, 300 - 100) > HOVER_RELEASE_PX)
  assert.equal(hoverTarget(layout, 302, 300, true, 'OHT-1'), 'OHT-3')
  assert.equal(hoverTarget(layout, 600, 600, true, 'OHT-1'), null)
  // 확대 판정: 전체 보기 축척보다 2% 넘게 크면
  assert.deepEqual([zoomedPastFit(1, 1), zoomedPastFit(1.02, 1), zoomedPastFit(1.05, 1)], [false, false, true])
})

console.log(`
${passed}개 통과`)
