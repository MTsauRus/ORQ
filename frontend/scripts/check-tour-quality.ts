// DSH-531 3D 견학 약한 자동 품질(quality.ts — 계산만). 실행: npm run test:map
// 1) 빠르면 그대로 2) 한동안 느리면 한 단계씩, 2 단계 아래로는 안 내려간다 3) 여유가 5초 이어지면 한 단계씩 되돌린다
// 4) 되돌리자마자 다시 느려지면 더 오래 기다린다 5) 멈춤(긴 간격)은 세지 않는다 6) 프레임 상한이 낮아도(30 fps) 그 간격이 기준
import assert from 'node:assert/strict'

import { QualityStepper, TOUR_QUALITY_DETAIL_M, TOUR_QUALITY_MAX_LEVEL, TOUR_QUALITY_PIXEL_RATIO } from '../src/map/tour/quality.ts'

let passed = 0
function check(name: string, fn: () => void) {
  fn()
  passed++
  console.log(`ok - ${name}`)
}

const B60 = 1000 / 60
/** gap 간격으로 ms 동안 그린다 → 마지막 단계 */
function run(q: QualityStepper, gap: number, ms: number, budget = B60): number {
  let level = q.level
  for (let t = 0; t < ms; t += gap) level = q.push(gap, budget)
  return level
}

check('단계 값: 자세한 부분 거리 60 → 40, 화면 배율은 마지막 단계에서만 1.5 → 1.25', () => {
  assert.deepEqual([...TOUR_QUALITY_DETAIL_M], [60, 40, 40])
  assert.deepEqual([...TOUR_QUALITY_PIXEL_RATIO], [1.5, 1.5, 1.25])
  assert.equal(TOUR_QUALITY_MAX_LEVEL, 2)
})

check('60 fps 로 잘 돌면 그대로(가끔 한 프레임 늦어도)', () => {
  const q = new QualityStepper()
  assert.equal(run(q, B60, 20000), 0)
  for (let i = 0; i < 600; i++) q.push(i % 40 === 0 ? 34 : B60, B60)
  assert.equal(q.level, 0)
})

check('한동안 느리면 2초 창마다 한 단계씩, 2 단계에서 멈춘다', () => {
  const q = new QualityStepper()
  assert.equal(run(q, 25, 1900), 0)
  assert.equal(run(q, 25, 200), 1)
  assert.equal(run(q, 25, 2100), 2)
  assert.equal(run(q, 25, 20000), 2)
})

check('여유가 5초 넘게 이어지면 한 단계씩 되돌린다', () => {
  const q = new QualityStepper()
  run(q, 25, 4200)
  assert.equal(q.level, 2)
  assert.equal(run(q, B60, 4100), 2)
  assert.equal(run(q, B60, 2100), 1)
  assert.equal(run(q, B60, 6100), 0)
  assert.equal(run(q, B60, 30000), 0)
})

check('되돌리자마자 다시 느려지면 다음에는 20초를 기다린다', () => {
  const q = new QualityStepper()
  run(q, 25, 2100)
  assert.equal(q.level, 1)
  run(q, B60, 6100)
  assert.equal(q.level, 0)
  run(q, 25, 2100)
  assert.equal(q.level, 1)
  assert.equal(run(q, B60, 12000), 1)
  assert.equal(run(q, B60, 10000), 0)
})

check('멈춤(긴 간격)은 세지 않고, 프레임 상한 30 fps 에서는 33 ms 가 기준', () => {
  const q = new QualityStepper()
  for (let i = 0; i < 20; i++) q.push(1500, B60)
  assert.equal(q.level, 0)
  assert.equal(run(q, 1000 / 30, 10000, 1000 / 30), 0)
  // 같은 간격을 60 fps 기준으로 보면 느림(앞 창에 남은 프레임이 섞여 두 창 안에)
  assert.equal(run(q, 1000 / 30, 4200, B60) >= 1, true)
})

console.log(`check-tour-quality: ${passed} passed`)