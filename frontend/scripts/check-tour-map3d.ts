// DSH-531 3D 견학 모드 맵 계산 검사(지어낸 map3d). 실행: npm run test:map
// 1) 응답 모양 확인 2) 레일 위 위치: 직선 · 경사 · 곡선(점) · 노드, 장면 좌표 변환 3) LOD 단계 · 상한 · 경계 여유
import assert from 'node:assert/strict'

import { DEFAULT_LOD, Map3dContractError, assignLod, indexMap3d, parseMap3d, poseOf, type Map3d } from '../src/map/tour/map3d.ts'

let passed = 0
function check(name: string, fn: () => void) {
  fn()
  passed++
  console.log(`ok - ${name}`)
}
const close = (a: number, b: number, eps = 1e-6) => Math.abs(a - b) <= eps

const map: Map3d = {
  schemaVersion: 1,
  kind: 'map3d',
  unit: 'mm',
  bounds: { minX: 0, minY: 0, maxX: 10000, maxY: 10000 },
  assumptions: [],
  nodes: [
    { id: 1, x: 0, y: 0, z: 3600 },
    { id: 2, x: 10000, y: 0, z: 3600 },
    { id: 3, x: 10000, y: 10000, z: 4000 },
  ],
  links: [
    { id: 11, from: 1, to: 2, length: 10000, curve: false, z: [3600, 3600] },
    // 경사 · 곡선: 점 3개(꺾인 선)로 근사
    { id: 12, from: 2, to: 3, length: 12000, curve: true, z: [3600, 4000], points: [[10000, 0, 3600], [12000, 5000, 3800], [10000, 10000, 4000]] },
  ],
  equipment: [],
  ports: [],
  stations: [],
}

check('응답 모양: kind · schemaVersion · 노드 · 링크 숫자가 아니면 Map3dContractError', () => {
  assert.equal(parseMap3d(map).nodes.length, 3)
  assert.throws(() => parseMap3d({ ...map, kind: 'x' }), Map3dContractError)
  assert.throws(() => parseMap3d({ ...map, nodes: [{ id: 1, x: 0, y: 0, z: 'a' }] }), Map3dContractError)
  assert.throws(() => parseMap3d({ ...map, links: [{ ...map.links[0], z: [1] }] }), Map3dContractError)
})

const idx = indexMap3d(parseMap3d(map))

check('장면 좌표: 맵 중심 원점 · mm → m · 높이 → +Y · 맵 +y → 장면 −Z', () => {
  const p = poseOf(idx, { node: 3 })!
  assert.ok(close(p.x, 5) && close(p.y, 4) && close(p.z, -5))
  const q = poseOf(idx, { node: 1 })!
  assert.ok(close(q.x, -5) && close(q.y, 3.6) && close(q.z, 5))
})

check('직선 링크: offset 비율대로 · 진행 방향 +X', () => {
  const p = poseOf(idx, { link: 11, offset: 2500 })!
  assert.ok(close(p.x, -2.5) && close(p.y, 3.6) && close(p.z, 5))
  assert.ok(close(p.dx, 1) && close(p.dy, 0) && close(p.dz, 0))
  const end = poseOf(idx, { link: 11, offset: 99999 })!
  assert.ok(close(end.x, 5), '끝을 넘는 offset 은 끝에')
})

check('곡선 · 경사 링크: 점 경로 위(높이도 경로 따라), 중간은 꺾인 점, 진행 방향은 구간 가운데에서 그 구간 방향 · 사이는 이어서', () => {
  // 경로 길이 비율 0.5 = 대칭이라 가운데 점(12000, 5000, 3800)
  const mid = poseOf(idx, { link: 12, offset: 6000 })!
  assert.ok(close(mid.x, 7, 1e-6) && close(mid.y, 3.8, 1e-6) && close(mid.z, 0, 1e-6))
  // 꺾인 점에서는 두 구간 방향의 가운데(대칭이라 맵 +y = 장면 −Z, 위로)
  assert.ok(close(mid.dx, 0, 1e-9) && mid.dz < 0 && mid.dy > 0)
  // 첫 구간 가운데: 그 구간 방향(+X · 맵 +y(장면 −Z) · 위로)
  const q1 = poseOf(idx, { link: 12, offset: 3000 })!
  const n1 = Math.hypot(2, 0.2, 5)
  assert.ok(close(q1.dx, 2 / n1) && close(q1.dy, 0.2 / n1) && close(q1.dz, -5 / n1))
  // 처음: 하나뿐인 앞 링크(11, +X) 방향에서 시작 — 링크가 바뀔 때 방향이 끊기지 않는다
  const start = poseOf(idx, { link: 12, offset: 0 })!
  assert.ok(close(start.y, 3.6) && close(start.dx, 1) && close(start.dy, 0) && close(start.dz, 0))
  // 끝: 뒤 링크가 없어 마지막 두 구간이 꺾이는 만큼 더 내다본 방향
  const end = poseOf(idx, { link: 12, offset: 12000 })!
  const q3 = poseOf(idx, { link: 12, offset: 9000 })!
  assert.ok(close(end.y, 4) && end.dx < q3.dx && q3.dx < 0)
})

check('모르는 링크 · 노드는 null, out 을 주면 같은 객체에 쓴다', () => {
  assert.equal(poseOf(idx, { link: 999, offset: 0 }), null)
  assert.equal(poseOf(idx, { node: 999 }), null)
  const out = { x: 0, y: 0, z: 0, dx: 0, dy: 0, dz: 0 }
  assert.equal(poseOf(idx, { link: 11, offset: 0 }, out), out)
})

check('LOD: 거리로 가까이 · 중간 · 멀리, 상한을 넘으면 먼 쪽부터 한 단계 내림, 경계 여유로 오가지 않음', () => {
  const n = 6
  const d = [10, 20, 40, 100, 200, 1000].map((m) => m * m)
  const d2 = Float64Array.from(d)
  const out = new Uint8Array(n)
  let r = assignLod(d2, n, DEFAULT_LOD, null, out)
  assert.deepEqual([...out], [0, 0, 1, 1, 2, 2])
  assert.deepEqual(r, { near: 2, mid: 2 })
  // 가까이 상한 1: 20 m 차량은 중간으로
  r = assignLod(d2, n, { ...DEFAULT_LOD, nearMax: 1, midMax: 1 }, null, out)
  assert.deepEqual([...out], [0, 1, 2, 2, 2, 2])
  // 경계 여유: 바로 전 가까이(0)였던 차량은 31 m(30 + 3 안)에서도 가까이 유지, 처음이면 중간
  const edge = Float64Array.from([31 * 31])
  const o1 = new Uint8Array(1)
  assignLod(edge, 1, DEFAULT_LOD, Uint8Array.from([0]), o1)
  assert.equal(o1[0], 0)
  assignLod(edge, 1, DEFAULT_LOD, null, o1)
  assert.equal(o1[0], 1)
})

console.log(`\n${passed}개 통과`)
