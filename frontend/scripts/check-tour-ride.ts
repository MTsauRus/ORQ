// DSH-531 3D 견학 따라 타기: 곡선에서 차량 방향 · 카메라 방향이 프레임마다 얼마나 바뀌는지(지어낸 맵). 실행: npm run test:map
// 곡선 링크는 점 9개(구간 8개)라 구간 방향을 그대로 쓰면 구간이 바뀌는 프레임에 방향이 한 번에 꺾인다(90° 곡선이면 11.25°씩).
// 1) 차량 방향은 곡선을 따라 이어지고 앞뒤 직선과 만나는 곳에서도 끊기지 않는다(그리는 자리는 그대로 꺾인 선 위)
// 2) 카메라 방향은 차량 방향을 짧게 따라가고(followYaw), 방향이 한 번에 바뀌어도 한 프레임에 튀지 않고 넘어가지도 않는다
import assert from 'node:assert/strict'

import { RIDE_YAW_FOLLOW_S, followYaw, indexMap3d, parseMap3d, poseOf, type Map3d } from '../src/map/tour/map3d.ts'

let passed = 0
function check(name: string, fn: () => void) {
  fn()
  passed++
  console.log(`ok - ${name}`)
}
const deg = (r: number) => (r * 180) / Math.PI
const wrap = (a: number) => Math.atan2(Math.sin(a), Math.cos(a))
const median = (a: number[]) => [...a].sort((x, y) => x - y)[a.length >> 1]

// 직선 10 m(+x) → 90° 곡선(반지름 2.13 m, 길이 약 3.35 m — 실제 맵 곡선의 가운데 크기, 점 9개) → 직선 10 m(+y)
const R = 2130
const POINTS = 9
const arc: [number, number, number][] = []
for (let i = 0; i < POINTS; i++) {
  const a = ((Math.PI / 2) * i) / (POINTS - 1)
  arc.push([10000 + R * Math.sin(a), R * (1 - Math.cos(a)), 3600])
}
const ARC_LEN = Math.round((Math.PI / 2) * R)
const map: Map3d = {
  schemaVersion: 1,
  kind: 'map3d',
  unit: 'mm',
  bounds: { minX: 0, minY: 0, maxX: 14000, maxY: 14000 },
  assumptions: [],
  nodes: [
    { id: 1, x: 0, y: 0, z: 3600 },
    { id: 2, x: 10000, y: 0, z: 3600 },
    { id: 3, x: 10000 + R, y: R, z: 3600 },
    { id: 4, x: 10000 + R, y: R + 10000, z: 3600 },
  ],
  links: [
    { id: 11, from: 1, to: 2, length: 10000, curve: false, z: [3600, 3600] },
    { id: 12, from: 2, to: 3, length: ARC_LEN, curve: true, z: [3600, 3600], points: arc },
    { id: 13, from: 3, to: 4, length: 10000, curve: false, z: [3600, 3600] },
  ],
  equipment: [],
  ports: [],
  stations: [],
}
const idx = indexMap3d(parseMap3d(map))

// 8 m/s · 120 fps: 프레임마다 66.7 mm. 직선 끝 3 m → 곡선 → 직선 처음 3 m
const FPS = 120
const STEP = 8000 / FPS
const route: { link: number; from: number; len: number }[] = [
  { link: 11, from: 7000, len: 10000 },
  { link: 12, from: 0, len: ARC_LEN },
  { link: 13, from: 0, len: 3000 },
]
interface Frame {
  link: number
  offset: number
  x: number
  z: number
  /** 차량 방향(지금 poseOf) */
  yaw: number
  /** 예전: 그 구간 방향 그대로 */
  segYaw: number
}
const frames: Frame[] = []
{
  let carry = 0
  for (const r of route) {
    let o = r.from + carry
    for (; o <= r.len; o += STEP) {
      const p = poseOf(idx, { link: r.link, offset: o })!
      let segYaw = Math.atan2(-p.dz, p.dx)
      if (r.link === 12) {
        // 예전 방식: offset 이 든 구간의 방향(점 사이 간격이 같은 원호라 구간 번호 = 비율 × 구간 수)
        const k = Math.min(POINTS - 2, Math.floor((o / r.len) * (POINTS - 1)))
        segYaw = Math.atan2(arc[k + 1][1] - arc[k][1], arc[k + 1][0] - arc[k][0])
      }
      frames.push({ link: r.link, offset: o, x: p.x, z: p.z, yaw: Math.atan2(-p.dz, p.dx), segYaw })
    }
    carry = o - r.len
  }
}
const steps = (ys: number[]) => ys.slice(1).map((y, i) => Math.abs(deg(wrap(y - ys[i]))))
/** 돌고 있는 프레임(가장 큰 변화의 10% 넘게)만의 가운데 값 */
const turningMedian = (d: number[]) => {
  const mx = Math.max(...d)
  return median(d.filter((v) => v > mx * 0.1))
}
const camera = (ys: number[]) => {
  const st = { yaw: ys[0], vel: 0 }
  return ys.map((y, i) => (i === 0 ? st.yaw : followYaw(st, y, 1 / FPS).yaw))
}
const curveFrames = frames.filter((f) => f.link === 12).length
const meanRate = 90 / curveFrames

const before = steps(frames.map((f) => f.segYaw))
const vehicle = steps(frames.map((f) => f.yaw))
const camYaw = camera(frames.map((f) => f.yaw))
const cam = steps(camYaw)
const fmt = (v: number) => v.toFixed(2)
console.log(
  `곡선 90° · 8 m/s · ${FPS} fps(곡선 ${curveFrames}프레임, 평균 ${fmt(meanRate)}°/프레임) — 프레임당 방향 변화(°)\n` +
    `  바꾸기 전(구간 방향 = 차량 · 카메라): 가장 큼 ${fmt(Math.max(...before))} · 가운데 ${fmt(median(before))} · 5° 넘게 꺾인 프레임 ${before.filter((v) => v > 5).length}개\n` +
    `  지금 차량 방향: 가장 큼 ${fmt(Math.max(...vehicle))} · 도는 동안 가운데 ${fmt(turningMedian(vehicle))} · 비 ${fmt(Math.max(...vehicle) / turningMedian(vehicle))}\n` +
    `  지금 카메라 방향: 가장 큼 ${fmt(Math.max(...cam))} · 도는 동안 가운데 ${fmt(turningMedian(cam))} · 비 ${fmt(Math.max(...cam) / turningMedian(cam))}`,
)

check('바꾸기 전 방식(구간 방향)은 구간이 바뀌는 프레임마다 방향이 한 번에 꺾인다(기준 수치)', () => {
  assert.ok(Math.max(...before) > 10, `가장 큰 변화 ${fmt(Math.max(...before))}°`)
  assert.equal(median(before), 0, '나머지 프레임은 0')
  assert.equal(before.filter((v) => v > 5).length, POINTS, '구간 경계 7번(11.25°) + 곡선 들어갈 때 · 나올 때(5.6°)')
})

check('차량 방향: 곡선을 따라 고르게 돈다 — 한 프레임에 평균의 1.3배 넘게 돌지 않고, 링크가 바뀌는 프레임도 같다', () => {
  assert.ok(Math.max(...vehicle) <= meanRate * 1.3, `가장 큰 변화 ${fmt(Math.max(...vehicle))}° > 평균 ${fmt(meanRate)}° × 1.3`)
  assert.ok(Math.max(...vehicle) / turningMedian(vehicle) < 1.3)
  // 곡선 처음 · 끝 방향 = 앞뒤 직선 방향
  const a = poseOf(idx, { link: 12, offset: 0 })!
  assert.ok(Math.abs(a.dx - 1) < 1e-9 && Math.abs(a.dz) < 1e-9, '곡선 처음 = 앞 직선 방향(+X)')
  const b = poseOf(idx, { link: 12, offset: ARC_LEN })!
  assert.ok(Math.abs(b.dx) < 1e-9 && Math.abs(b.dz + 1) < 1e-9, '곡선 끝 = 뒤 직선 방향(맵 +y = 장면 −Z)')
  // 노드 위(진행 링크 = 곡선)도 같은 방향
  const n = poseOf(idx, { node: 2 }, undefined, 12)!
  assert.ok(Math.abs(n.dx - 1) < 1e-9 && Math.abs(n.dz) < 1e-9)
  // 전체로 90° 돈다
  assert.ok(Math.abs(vehicle.reduce((s, v) => s + v, 0) - 90) < 1e-6)
})

check('그리는 자리는 그대로: 곡선 위 자리는 점을 이은 꺾인 선 위(방향만 이었다)', () => {
  for (let k = 0; k < POINTS - 1; k++) {
    // 구간 가운데 = 두 점의 가운데
    const p = poseOf(idx, { link: 12, offset: (ARC_LEN * (k + 0.5)) / (POINTS - 1) })!
    const mx = ((arc[k][0] + arc[k + 1][0]) / 2 - idx.cx) / 1000
    const mz = -((arc[k][1] + arc[k + 1][1]) / 2 - idx.cy) / 1000
    assert.ok(Math.abs(p.x - mx) < 1e-6 && Math.abs(p.z - mz) < 1e-6, `구간 ${k}`)
    // 구간 가운데의 방향 = 그 구간 방향
    const want = Math.atan2(arc[k + 1][1] - arc[k][1], arc[k + 1][0] - arc[k][0])
    assert.ok(Math.abs(wrap(Math.atan2(-p.dz, p.dx) - want)) < 1e-6, `구간 ${k} 방향`)
  }
})

check('카메라 방향: 차량보다 크게 돌지 않고 · 프레임 사이 변화가 고르고 · 뒤처짐은 따라가는 시간만큼 · 곡선 뒤 곧 맞는다', () => {
  assert.ok(Math.max(...cam) <= Math.max(...vehicle) + 1e-9)
  assert.ok(Math.max(...cam) / turningMedian(cam) < 1.3)
  // 프레임 사이 변화의 변화(덜컥거림): 평균 회전의 0.3배 안
  const jerk = Math.max(...cam.slice(1).map((v, i) => Math.abs(v - cam[i])))
  assert.ok(jerk < meanRate * 0.3, `프레임 사이 변화의 변화 ${fmt(jerk)}°`)
  // 뒤처진 각: 회전 속도 × 따라가는 시간 안(+ 10%)
  const lag = Math.max(...frames.map((f, i) => Math.abs(deg(wrap(f.yaw - camYaw[i])))))
  assert.ok(lag <= meanRate * FPS * RIDE_YAW_FOLLOW_S * 1.1, `뒤처짐 ${fmt(lag)}°`)
  // 곡선을 나온 뒤 0.3초면 0.5° 안
  const lastCurve = frames.map((f) => f.link).lastIndexOf(12)
  const after = lastCurve + Math.round(0.3 * FPS)
  assert.ok(Math.abs(deg(wrap(frames[after].yaw - camYaw[after]))) < 0.5)
  console.log(`  카메라 뒤처짐 가장 큼 ${fmt(lag)}° · 프레임 사이 변화의 변화 ${fmt(jerk)}°`)
})

check('카메라 방향: 차량 방향이 한 번에 17° 바뀌어도(분기 · 꺾인 노드) 첫 프레임 1° 안 · 넘어가지 않고 · 0.3초면 0.5° 안, ±180° 는 가까운 쪽으로', () => {
  const target = (17 * Math.PI) / 180
  const st = { yaw: 0, vel: 0 }
  let prev = 0
  let first = 0
  for (let i = 0; i < Math.round(0.3 * FPS); i++) {
    followYaw(st, target, 1 / FPS)
    if (i === 0) first = deg(st.yaw)
    assert.ok(st.yaw >= prev - 1e-12 && st.yaw <= target + 1e-12, '한쪽으로만, 넘어가지 않는다')
    prev = st.yaw
  }
  assert.ok(first < 1, `첫 프레임 ${fmt(first)}°`)
  assert.ok(deg(target - st.yaw) < 0.5)
  // 170° → −170°: 20° 만 돈다(340° 가 아니라)
  const w = { yaw: (170 * Math.PI) / 180, vel: 0 }
  followYaw(w, (-170 * Math.PI) / 180, 1 / FPS)
  assert.ok(Math.abs(deg(wrap(w.yaw - (170 * Math.PI) / 180))) < 1)
  for (let i = 0; i < FPS; i++) followYaw(w, (-170 * Math.PI) / 180, 1 / FPS)
  assert.ok(Math.abs(deg(wrap(w.yaw - (-170 * Math.PI) / 180))) < 0.01)
  // 프레임 시간이 달라도(60 fps · 한 번 100 ms) 넘어가지 않는다
  const v = { yaw: 0, vel: 0 }
  for (const dt of [1 / 60, 0.1, 1 / 60, 1 / 240]) {
    followYaw(v, target, dt)
    assert.ok(v.yaw <= target + 1e-12)
  }
  console.log(`  17° 한 번에 바뀜: 바꾸기 전 카메라 17.00°/프레임 → 지금 첫 프레임 ${fmt(first)}°`)
})

console.log(`\n${passed}개 통과`)
