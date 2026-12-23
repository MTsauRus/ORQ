// DSH-531 3D 견학 모드 이재 어댑터 검사(transfer.ts · scenario.ts, 지어낸 차량 ID). 실행: npm run test:map
// 1) 단계 순서(OHT 기준 이름 — UNLOADING 집기 · LOADING 놓기) 2) FOUP 위치 · 낙하 방지 3) MAIN 상태 어댑터: 상태가 바뀌면 남은 단계를 마저 끝냄 ·
// 싣고 있음 4) 시나리오 JSON 형식 · 재생 · 포트 지정
import assert from 'node:assert/strict'

import { ScenarioError, ScenarioTransfers, parseScenario } from '../src/map/tour/scenario.ts'
import { MainStateTransfers, snapshotAt, stepsTotal, transferSteps } from '../src/map/tour/transfer.ts'

let passed = 0
function check(name: string, fn: () => void) {
  fn()
  passed++
  console.log(`ok - ${name}`)
}

check('단계 순서: LOADING 은 낙하 방지 풀기부터, UNLOADING 은 낙하 방지 잠금으로 끝, 호이스트 2.5~4.5초', () => {
  const load = transferSteps('LOADING', 'V-1').map((s) => s.phase)
  const unload = transferSteps('UNLOADING', 'V-1').map((s) => s.phase)
  assert.deepEqual(load, ['antidrop-unlock', 'station-check', 'slide-out', 'hoist-down', 'grip', 'hoist-up', 'slide-home'])
  assert.deepEqual(unload, ['station-check', 'slide-out', 'hoist-down', 'grip', 'hoist-up', 'slide-home', 'antidrop-lock'])
  for (const id of ['A', 'B', 'C', 'OHT-0001']) {
    const h = transferSteps('LOADING', id).find((s) => s.phase === 'hoist-down')!.dur
    assert.ok(h >= 2.5 && h <= 4.5, `${id} ${h}`)
  }
  assert.equal(transferSteps('LOADING', 'X')[3].dur, transferSteps('LOADING', 'X')[3].dur, '같은 ID 는 같은 시간')
})

check('FOUP 위치: UNLOADING 은 포트 → 집은 뒤 차량, LOADING 은 차량 → 놓은 뒤 포트. 호이스트는 내림 끝 · 집기 동안 1', () => {
  const steps = transferSteps('UNLOADING', 'V-2')
  const at = (phase: string, f: number) => {
    let acc = 0
    for (const s of steps) {
      if (s.phase === phase) return acc + s.dur * f
      acc += s.dur
    }
    throw new Error(phase)
  }
  assert.equal(snapshotAt('UNLOADING', steps, 0).foup, 'port')
  assert.equal(snapshotAt('UNLOADING', steps, at('grip', 0.2)).hoist, 1)
  assert.equal(snapshotAt('UNLOADING', steps, at('grip', 0.2)).foup, 'port')
  assert.equal(snapshotAt('UNLOADING', steps, at('grip', 0.8)).foup, 'vehicle')
  assert.equal(snapshotAt('UNLOADING', steps, at('hoist-up', 0.5)).foup, 'vehicle')
  const end = snapshotAt('UNLOADING', steps, stepsTotal(steps))
  assert.equal(end.phase, 'done')
  assert.equal(end.hoist, 0)
  assert.equal(end.antidrop, 0, '실으면 낙하 방지 잠금')
  const lsteps = transferSteps('LOADING', 'V-2')
  assert.equal(snapshotAt('LOADING', lsteps, 0).antidrop, 0, '실은 차는 잠긴 채 시작')
  assert.equal(snapshotAt('LOADING', lsteps, 0.5).foup, 'vehicle')
  assert.equal(snapshotAt('LOADING', lsteps, stepsTotal(lsteps)).foup, 'port')
  // 슬라이드: 내림 동안 1(목표 옆), 복귀 끝 0
  const sDown = snapshotAt('LOADING', lsteps, 0.4 + 0.3 + 0.9 + 0.1)
  assert.equal(sDown.phase, 'hoist-down')
  assert.equal(sDown.slide, 1)
})

check('MAIN 상태 어댑터: 시작 · 상태가 바뀌면 남은 단계를 3배 빨리 끝낸 뒤 null · UNLOADING 끝이면 싣고 있음', () => {
  const tr = new MainStateTransfers()
  tr.setMainStates(new Map([['V-3', 'UNLOADING']]), 0)
  assert.equal(tr.active, 1)
  assert.equal(tr.at('V-3', 100)?.kind, 'UNLOADING')
  assert.equal(tr.carrying('V-3'), false)
  // 2초 뒤 상태가 바뀜(서버는 이미 DRIVING) — 바로 끊지 않고 마저 그린다
  tr.setMainStates(new Map([['V-3', 'DRIVING']]), 2000)
  assert.notEqual(tr.at('V-3', 2100), null)
  const total = stepsTotal(transferSteps('UNLOADING', 'V-3'))
  const doneAt = 2000 + ((total - 2) / 3) * 1000 + 10
  assert.equal(tr.at('V-3', doneAt), null)
  assert.equal(tr.carrying('V-3'), true)
  assert.equal(tr.active, 0)
  assert.equal(tr.mainState('V-3'), 'DRIVING')
  // 다음 LOADING 끝나면 빈 차
  tr.setMainStates(new Map([['V-3', 'LOADING']]), 100_000)
  tr.setMainStates(new Map([['V-3', 'READY']]), 100_000 + 60_000)
  assert.equal(tr.at('V-3', 100_000 + 60_001), null)
  assert.equal(tr.carrying('V-3'), false)
})

check('호이스트 로그: 다 올라온 뒤 1.5초 끊기면 끝 · 내려간 채 끊기면(집기 실패 → 알람) 마지막 위치 그대로', () => {
  const tr = new MainStateTransfers()
  // 정상: 목표 2,000 mm, 0.1초마다 내림 → 바닥에서 0.6초 끊김 → 올림 → 1.5초 끊김이면 끝(실음)
  let t = 1000
  tr.hoist('V-7', null, 2000, t)
  for (let a = 0; a <= 2000; a += 200, t += 100) tr.hoist('V-7', a, null, t)
  assert.equal(tr.at('V-7', t)?.handed, true)
  t += 600
  assert.equal(tr.at('V-7', t)?.phase, 'grip', '바닥 0.6초 끊김은 이재 중')
  for (let a = 2000; a >= 0; a -= 200, t += 100) tr.hoist('V-7', a, null, t)
  assert.notEqual(tr.at('V-7', t), null)
  assert.equal(tr.at('V-7', t + 1500), null, '다 올라온 뒤 끊기면 끝')
  assert.equal(tr.carrying('V-7'), true)
  // 집기 실패: 2,021 mm 에서 멈춘 채 94.7초 로그 없음 — 그림은 남고 호이스트는 바닥 그대로
  const f = new MainStateTransfers()
  t = 1000
  f.hoist('V-8', null, 2021, t)
  for (let a = 0; a <= 2021; a += 200, t += 100) f.hoist('V-8', Math.min(a, 2021), null, t)
  f.hoist('V-8', 2021, null, t)
  // 다른 차들의 호이스트 로그는 계속 온다(로그 모드 유지)
  f.hoist('V-other', null, 1000, t + 94_000)
  const stuck = f.at('V-8', t + 94_700)
  assert.notEqual(stuck, null, '내려간 채 끊겨도 지우지 않는다')
  assert.ok(stuck!.hoist > 0.95, `마지막 깊이 그대로 ${stuck!.hoist}`)
  // 복구: 올라오는 로그가 다시 오면 같은 이재로 이어 가고, 다 올라온 뒤 끊기면 끝
  t += 94_700
  for (let a = 2021; a >= 0; a -= 200, t += 100) f.hoist('V-8', Math.max(a, 0), null, t)
  f.hoist('V-8', 0, null, t)
  assert.equal(f.at('V-8', t)?.phase, 'hoist-up')
  assert.equal(f.at('V-8', t + 1500), null)
  // 상한: 내려간 채 5분 넘게 아무 로그도 없으면 지운다
  const g = new MainStateTransfers()
  g.hoist('V-9', null, 2000, 0)
  g.hoist('V-9', 1500, null, 100)
  g.hoist('V-other', null, 1000, 199_000)
  assert.notEqual(g.at('V-9', 200_000), null)
  g.hoist('V-other', null, 1000, 299_000)
  assert.equal(g.at('V-9', 300_200), null)
})

check('시나리오 JSON: 형식 검사(몇 번째 이벤트) · at 정렬 · 재생 · 포트 지정 · hoistSec · loop', () => {
  assert.throws(() => parseScenario({ kind: 'x' }), ScenarioError)
  assert.throws(() => parseScenario({ schemaVersion: 1, kind: 'oht-tour-scenario', events: [{ at: 0, vehicle: 'V', kind: 'MOVE' }] }), /이벤트 0/)
  const sc = parseScenario({
    schemaVersion: 1,
    kind: 'oht-tour-scenario',
    loop: true,
    events: [
      { at: 20, vehicle: 'V-4', kind: 'LOADING' },
      { at: 0, vehicle: 'V-4', kind: 'UNLOADING', port: 'P-9', hoistSec: 2 },
    ],
  })
  assert.deepEqual(sc.events.map((e) => e.at), [0, 20])
  let now = 0
  const tr = new ScenarioTransfers(sc, 0, () => now)
  const s1 = tr.at('V-4', 500)!
  assert.equal(s1.kind, 'UNLOADING')
  assert.equal(s1.portId, 'P-9')
  assert.equal(tr.at('V-5', 500), null)
  // hoistSec 2: 단계 합 = 0.3 + 0.9 + 2 + 0.6 + 2 + 0.9 + 0.4 = 7.1초
  assert.equal(tr.at('V-4', 7200), null)
  now = 10_000
  assert.equal(tr.carrying('V-4'), true)
  assert.equal(tr.active, 0)
  now = 21_000
  assert.equal(tr.mainState('V-4'), 'LOADING')
  // loop: 한 바퀴 = 마지막 끝 + 1초 뒤 처음부터
  const period = 20 + stepsTotal(transferSteps('LOADING', 'V-4')) + 1
  assert.equal(tr.at('V-4', period * 1000 + 500)?.kind, 'UNLOADING')
})

console.log(`\n${passed}개 통과`)
