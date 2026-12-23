// DSH-531 3D 견학 OHT 경고등(beacon.ts — 계산만). 실행: npm run test:map
// 1) 깜빡임은 시각만으로 정해진다(2 Hz · 반반) 2) 그리는 횟수가 달라도 켜진 시간 비율이 같다 3) 이상(abnormal) 차량만 켠다
import assert from 'node:assert/strict'

import { TOUR_BEACON_BLINK_HZ, TOUR_BEACON_DUTY, beaconLit, beaconOn } from '../src/map/tour/beacon.ts'

let passed = 0
function check(name: string, fn: () => void) {
  fn()
  passed++
  console.log(`ok - ${name}`)
}

check('깜빡임: 2 Hz — 0.25초 켜짐 · 0.25초 꺼짐, 같은 시각이면 같은 값', () => {
  assert.equal(TOUR_BEACON_BLINK_HZ, 2)
  assert.equal(TOUR_BEACON_DUTY, 0.5)
  for (const [ms, on] of [[0, true], [100, true], [249, true], [250, false], [499, false], [500, true], [749, true], [750, false], [1000, true], [123456.7, false]] as const) {
    assert.equal(beaconOn(ms), on, `${ms} ms`)
    assert.equal(beaconOn(ms), beaconOn(ms))
  }
  // 짧게 번쩍(4 Hz, 20%) · 0 Hz 면 늘 켜짐
  assert.equal(beaconOn(40, 4, 0.2), true)
  assert.equal(beaconOn(60, 4, 0.2), false)
  assert.equal(beaconOn(260, 4, 0.2), true)
  assert.equal(beaconOn(999, 0), true)
})

check('그리는 횟수(60 · 30 fps)가 달라도 켜진 비율은 반, 1초에 두 번 켜진다', () => {
  for (const fps of [60, 30, 120]) {
    let on = 0
    let rises = 0
    let prev = false
    const frames = fps * 10
    for (let f = 0; f < frames; f++) {
      const v = beaconOn(5000.5 + (f * 1000) / fps)
      if (v) on++
      if (v && !prev) rises++
      prev = v
    }
    // 프레임 간격만큼은 어긋날 수 있다(30 fps: 0.25초 = 7.5 프레임)
    assert.ok(Math.abs(on / frames - 0.5) < 0.05, `${fps} fps 켜진 비율 ${on / frames}`)
    assert.ok(rises === 20 || rises === 21, `${fps} fps 켜진 횟수 ${rises}`)
  }
})

check('이상(abnormal) 차량만 켠다', () => {
  assert.equal(beaconLit('abnormal'), true)
  for (const c of ['normal', 'waiting', 'silent', 'unknown', undefined, null]) assert.equal(beaconLit(c), false)
  const lit = [{ id: 'A', control: 'normal' }, { id: 'B', control: 'abnormal' }, { id: 'C' }, { id: 'D', control: 'abnormal' }].filter((v) => beaconLit(v.control)).map((v) => v.id)
  assert.deepEqual(lit, ['B', 'D'])
})

console.log(`check-tour-beacon: ${passed} passed`)