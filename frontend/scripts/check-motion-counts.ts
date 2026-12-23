// DSH-523 상단 현황 운행 중 · 대기 중 세기(src/map/position/motionCounts.ts). 지어낸 상태만 쓴다. 실행: npm run test:map
import assert from 'node:assert/strict'
import { applyControl, countMotion, filterByControl, filterByIds, listedOnly, motionStripView, withControl } from '../src/map/position/motionCounts.ts'
import { TARGET_INTERVAL_MS, createFramePacer } from '../src/map/position/framePacer.ts'
import { VEHICLE_STATE_STYLE, vehicleColor } from '../src/map/position/style.ts'
import { CONTROL_STYLE, type ControlState } from '../src/devices/controlState.ts'
import type { MotionState } from '../src/map/position/model.ts'

let passed = 0
function check(name: string, fn: () => void) {
  fn()
  passed++
  console.log(`ok - ${name}`)
}
const ps = (...states: MotionState[]) => states.map((state) => ({ state }))

check('상태별로 센다(다섯 상태 모두)', () => {
  assert.deepEqual(countMotion(ps('moving', 'moving', 'stopped', 'waiting', 'offline', 'unknown')),
    { moving: 2, stopped: 1, waiting: 1, offline: 1, unknown: 1 })
})

check('운행 중 = 주행, 대기 중 = 정지 + 구간 대기, 무수신 · 근거 없음은 세지 않음', () => {
  const v = motionStripView({ session: true, feedLabel: '실시간', vehicles: 7, states: ps('moving', 'moving', 'moving', 'stopped', 'waiting', 'offline', 'unknown') })
  assert.equal(v.running, 3)
  assert.equal(v.idle, 2)
  assert.match(v.title, /정지 1 \+ 구간 대기 1/)
  assert.match(v.title, /무수신 1/)
})

check('연결이 없으면(다른 화면) 숫자 없이 안내', () => {
  const v = motionStripView({ session: false })
  assert.deepEqual([v.running, v.idle], [null, null])
  assert.match(v.title, /전체 관제/)
})

check('차량은 받았는데 위치를 아직 못 냈으면 0대가 아니라 준비 중', () => {
  const v = motionStripView({ session: true, feedLabel: '처음 상태 받는 중', vehicles: 5, states: [] })
  assert.deepEqual([v.running, v.idle], [null, null])
  assert.match(v.title, /준비 중/)
})

check('첫 상태를 받기 전(연결 중 · 처음 상태 받는 중 · 다시 연결 중이고 위치 없음)이면 0대가 아니라 준비 중', () => {
  for (const feedLabel of ['연결 중', '처음 상태 받는 중', '연결 끊김 · 다시 연결 중']) {
    const v = motionStripView({ session: true, ready: false, feedLabel, vehicles: 0, states: [] })
    assert.deepEqual([v.running, v.idle], [null, null], feedLabel)
  }
  // 다시 연결 중이라도 마지막 위치가 있으면 센다
  const kept = motionStripView({ session: true, ready: false, feedLabel: '연결 끊김 · 다시 연결 중', vehicles: 2, states: ps('moving', 'stopped') })
  assert.deepEqual([kept.running, kept.idle], [1, 1])
})

check('받은 차량이 정말 0대면 0', () => {
  const v = motionStripView({ session: true, ready: true, feedLabel: '실시간', vehicles: 0, states: [] })
  assert.deepEqual([v.running, v.idle], [0, 0])
})

check('지도 상태 필터(DSH-524): 고른 장비만, 상세로 고른 차량은 남김, 필터 없으면 그대로', () => {
  const pos = [
    { vehicleId: 'OHT-1', state: 'moving' as MotionState },
    { vehicleId: 'OHT-2', state: 'stopped' as MotionState },
    { vehicleId: 'OHT-3', state: 'waiting' as MotionState },
  ]
  assert.equal(filterByIds(pos, null), pos)
  assert.deepEqual(filterByIds(pos, new Set(['OHT-2'])).map((p) => p.vehicleId), ['OHT-2'])
  assert.deepEqual(filterByIds(pos, new Set(['OHT-2']), 'OHT-3').map((p) => p.vehicleId), ['OHT-2', 'OHT-3'])
  assert.deepEqual(filterByIds(pos, new Set()), [])
})

check('지도 OHT 색(DSH-524): 관제 상태를 붙이고(목록에 없으면 unknown) 그 색 = 상단 바 색, 관제 상태가 없으면(전체 관제 밖) 운행 상태 색', () => {
  const pos: { vehicleId: string; state: MotionState; control?: 'abnormal' | 'normal' | 'waiting' | 'silent' | 'unknown' }[] = [
    { vehicleId: 'OHT-1', state: 'moving' as MotionState },
    { vehicleId: 'OHT-2', state: 'stopped' as MotionState },
    { vehicleId: 'OHT-3', state: 'waiting' as MotionState },
  ]
  assert.equal(withControl(pos, null), pos)
  const out = withControl(pos, new Map([['OHT-1', 'normal'], ['OHT-2', 'waiting']] as const))
  assert.deepEqual(out.map((p) => p.control), ['normal', 'waiting', 'unknown'])
  assert.deepEqual(out.map(vehicleColor), [CONTROL_STYLE.normal.color, CONTROL_STYLE.waiting.color, CONTROL_STYLE.unknown.color])
  assert.equal(vehicleColor(pos[2]), VEHICLE_STATE_STYLE.waiting.color)
  assert.equal(vehicleColor({ state: 'moving', control: 'abnormal' }), CONTROL_STYLE.abnormal.color)
})

check('상태 필터는 지도 색과 같은 기준: 서버가 구간 대기여도 움직이면 주행, 서버가 주행이어도 대기 중이면 구간 대기, 이상 · 무수신은 서버 그대로', () => {
  const v = (vehicleId: string, state: 'moving' | 'waiting' | 'stopped', control: 'abnormal' | 'normal' | 'waiting' | 'silent') => ({ vehicleId, state, control })
  const list = [v('A', 'moving', 'waiting'), v('B', 'waiting', 'normal'), v('C', 'stopped', 'waiting'), v('D', 'moving', 'abnormal'), v('E', 'stopped', 'silent')]
  assert.deepEqual(filterByControl(list, 'normal').map((p) => p.vehicleId), ['A'])
  assert.deepEqual(filterByControl(list, 'waiting').map((p) => p.vehicleId), ['B', 'C'])
  assert.deepEqual(filterByControl(list, 'abnormal').map((p) => p.vehicleId), ['D'])
  assert.deepEqual(filterByControl(list, 'silent', 'A').map((p) => p.vehicleId), ['A', 'E'])
  assert.equal(filterByControl(list, null), list)
})

check('DSH-529 applyControl: withControl 과 같은 색, 객체는 복사하지 않고 그 자리에 · 상태 없으면 그대로', () => {
  const states = new Map([['OHT-1', 'normal'], ['OHT-2', 'abnormal']] as const)
  type P = { vehicleId: string; state: MotionState; control?: ControlState | 'unknown' }
  const mk = (): P[] => [{ vehicleId: 'OHT-1', state: 'moving' }, { vehicleId: 'OHT-2', state: 'stopped' }, { vehicleId: 'OHT-3', state: 'waiting' }]
  const a = mk()
  const first = a[0]
  const out = applyControl(a, states)
  assert.equal(out, a, '같은 배열')
  assert.equal(out[0], first, '같은 객체')
  assert.deepEqual(out.map((p) => p.control), withControl(mk(), states).map((p) => p.control))
  // 다시 부르면 다시 쓴다(상태가 바뀌어도 맞음)
  applyControl(a, new Map([['OHT-1', 'silent']] as const))
  assert.deepEqual(a.map((p) => p.control), ['silent', 'unknown', 'unknown'])
  const b = mk()
  assert.equal(applyControl(b, null), b)
  assert.ok(b.every((p) => !('control' in p)))
})

check('FIX-1112 장비 상태 목록에 없는 차량(지난 실험 차량)은 지도에서 뺀다 · 목록의 판정 없는 장비(unknown)와 고른 차량은 남김 · 목록이 없으면 그대로', () => {
  const pos = [{ vehicleId: 'OHT-1' }, { vehicleId: 'OHT-2' }, { vehicleId: 'OLD-1' }, { vehicleId: 'OLD-2' }]
  const states = new Map([['OHT-1', 'normal'], ['OHT-2', 'unknown']] as const)
  assert.deepEqual(listedOnly(pos, states).map((p) => p.vehicleId), ['OHT-1', 'OHT-2'])
  assert.deepEqual(listedOnly(pos, states, 'OLD-2').map((p) => p.vehicleId), ['OHT-1', 'OHT-2', 'OLD-2'])
  assert.equal(listedOnly(pos, null), pos, '장비 상태를 모르면 그대로(전체 관제 밖)')
  const all = pos.slice(0, 2)
  assert.equal(listedOnly(all, states), all, '뺄 것이 없으면 같은 배열')
  assert.deepEqual(listedOnly(pos, new Map()), [], '목록이 비면(모두 조용함) 아무것도 그리지 않음')
})

check('DSH-530 지도 갱신 간격: 화면 주사율과 상관없이 초당 약 30번, N 프레임에 한 번으로 고르게(60 Hz → 2 · 75 Hz → 2 · 120 Hz → 4 · 144 Hz → 5 · 30 Hz → 1)', () => {
  for (const [hz, stride] of [[60, 2], [120, 4], [144, 5], [75, 2], [30, 1]] as const) {
    const p = createFramePacer()
    let t = 0
    const due: number[] = []
    for (let i = 0; i < hz * 3; i++, t += 1000 / hz) if (p.due(t)) due.push(i)
    assert.equal(p.stride, stride, `${hz} Hz stride`)
    // 마지막 1초: 갱신 수 약 30(±25%), 간격이 모두 같은 프레임 수
    const last = due.filter((i) => i >= hz * 2)
    assert.ok(Math.abs(last.length - hz / stride) <= 2 && last.length >= 22 && last.length <= 38, `${hz} Hz 1초에 ${last.length}번`)
    const gaps = new Set(last.slice(1).map((v, k) => v - last[k]))
    assert.deepEqual([...gaps], [stride], `${hz} Hz 간격이 고르다`)
  }
  // 탭 전환 같은 긴 간격은 주사율 추정에 넣지 않는다
  const p = createFramePacer()
  let t = 0
  for (let i = 0; i < 60; i++, t += 1000 / 60) p.due(t)
  p.due(t + 5000)
  assert.equal(p.stride, 2)
  assert.ok(TARGET_INTERVAL_MS > 33 && TARGET_INTERVAL_MS < 34)
})

console.log(`\n${passed}개 통과`)
