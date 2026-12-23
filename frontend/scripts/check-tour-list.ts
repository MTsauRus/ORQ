// DSH-531 3D 견학 기기 목록 드롭다운: 그리는 줄 수와 굴릴 때 다시 그리는 횟수(계산만 — 화면 없이). 실행: npm run test:map
// 1) 1,000대여도 그리는 줄은 보이는 줄 + 여유뿐 2) 어느 굴린 자리에서도 보이는 줄이 다 그려져 있다
// 3) 굴릴 때 다시 그리기는 묶음이 바뀔 때만(예전: 스크롤 이벤트마다) 4) 위치 프레임은 목록을 다시 그리게 하지 않는다
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'

import { BLOCK, OVERSCAN, ROW_H, VIEW_H, blockAt, rowsOf } from '../src/map/tour/listWindow.ts'

let passed = 0
function check(name: string, fn: () => void) {
  fn()
  passed++
  console.log(`ok - ${name}`)
}

const VEHICLES = 1000
/** 목록이 한 번에 보이는 대수(TourVehicleSearch SHOW) */
const SHOWN = 300
const VISIBLE = Math.ceil(VIEW_H / ROW_H)

/** 굴린 자리 순서(맨 위 → 맨 아래 → 맨 위, 프레임마다 px 씩) */
function trace(count: number, px: number): number[] {
  const max = Math.max(0, count * ROW_H - VIEW_H)
  const out: number[] = []
  for (let y = px; y < max; y += px) out.push(y)
  out.push(max)
  for (let y = max - px; y > 0; y -= px) out.push(y)
  out.push(0)
  return out
}

/** 예전: 굴린 자리(px)가 상태 — 값이 바뀌는 스크롤 이벤트마다 다시 그린다 */
function rendersOld(ys: number[]): number {
  let n = 0
  let state = 0
  for (const y of ys) {
    if (y !== state) n++
    state = y
  }
  return n
}

/** 지금: 묶음 번호가 상태 — 같은 값이면 다시 그리지 않는다. 다시 그린 횟수와 새로 만든 줄 수 */
function rendersNew(ys: number[], count: number): { renders: number; rowsMade: number } {
  let renders = 0
  let rowsMade = 0
  let state = 0
  for (const y of ys) {
    const b = blockAt(y)
    if (b === state) continue
    const was = rowsOf(state, count)
    const now = rowsOf(b, count)
    for (let i = now.first; i < now.last; i++) if (i < was.first || i >= was.last) rowsMade++
    state = b
    renders++
  }
  return { renders, rowsMade }
}

check(`그리는 줄 수: ${VEHICLES.toLocaleString()}대여도 보이는 ${VISIBLE}줄 + 여유(가장 많이 ${VISIBLE + BLOCK + 2 * OVERSCAN}줄)`, () => {
  let most = 0
  for (const count of [SHOWN, VEHICLES]) {
    for (let b = 0; b <= blockAt(count * ROW_H); b++) {
      const { first, last } = rowsOf(b, count)
      assert.ok(first >= 0 && last <= count && first <= last)
      most = Math.max(most, last - first)
    }
  }
  assert.ok(most <= VISIBLE + BLOCK + 2 * OVERSCAN, `${most}줄`)
  const top = rowsOf(0, VEHICLES)
  console.log(`  ${VEHICLES.toLocaleString()}대: 맨 위에서 ${top.last - top.first}줄 · 가장 많을 때 ${most}줄(예전 ${VISIBLE + 2 * OVERSCAN}줄)`)
  // 적은 목록 · 빈 목록
  assert.deepEqual(rowsOf(0, 5), { first: 0, last: 5 })
  assert.deepEqual(rowsOf(0, 0), { first: 0, last: 0 })
  assert.deepEqual(rowsOf(99, 5), { first: 5, last: 5 }, '목록이 줄어든 뒤 남은 묶음 번호 — 빈 범위(곧 맨 위로 돌린다)')
})

check('어느 굴린 자리(1px 마다)에서도 보이는 줄 + 앞뒤 여유가 그려져 있다', () => {
  for (const count of [SHOWN, VEHICLES, 7]) {
    const max = Math.max(0, count * ROW_H - VIEW_H)
    for (let y = 0; y <= max; y++) {
      const { first, last } = rowsOf(blockAt(y), count)
      const firstVisible = Math.floor(y / ROW_H)
      const lastVisible = Math.min(count, Math.ceil((y + VIEW_H) / ROW_H))
      assert.ok(first <= Math.max(0, firstVisible - OVERSCAN) && last >= Math.min(count, lastVisible + OVERSCAN), `count ${count} y ${y}`)
    }
  }
})

check('굴릴 때 다시 그리기: 묶음이 바뀔 때만(예전에는 스크롤 이벤트마다)', () => {
  // 휠 · 스크롤 막대로 굴림: 프레임마다 7px(천천히) · 40px(빨리)
  for (const px of [7, 40]) {
    const ys = trace(SHOWN, px)
    const old = rendersOld(ys)
    const now = rendersNew(ys, SHOWN)
    console.log(`  ${SHOWN}줄을 프레임마다 ${px}px 로 끝까지 갔다 옴: 스크롤 이벤트 ${ys.length}번 — 다시 그리기 예전 ${old}번 → 지금 ${now.renders}번(새로 만든 줄 ${now.rowsMade}개)`)
    assert.equal(old, ys.length)
    // 한 번 지나갈 때 묶음 수만큼, 갔다 오니 두 배
    assert.ok(now.renders <= 2 * blockAt(SHOWN * ROW_H - VIEW_H))
    assert.ok(now.renders * (px === 7 ? 30 : 5) <= old, `${now.renders} vs ${old}`)
  }
  // 같은 묶음 안에서 오르내리면 0번
  assert.equal(rendersNew([10, 200, 30, 239, 0], SHOWN).renders, 0)
})

check('위치 프레임(초당 30번)은 목록을 다시 그리게 하지 않는다: 목록 상태는 열 때 찍은 목록 · 검색어 · 고른 줄 · 묶음 번호뿐', () => {
  const src = readFileSync(new URL('../src/pages/TourVehicleSearch.tsx', import.meta.url), 'utf8')
  // 스크롤은 묶음 번호로만 상태를 바꾼다(굴린 자리 px 를 상태로 두지 않는다)
  assert.ok(src.includes('setBlock(blockAt(e.currentTarget.scrollTop))'))
  assert.ok(!/useState[^\n]*scrollTop/i.test(src))
  // 차량 목록은 열 때 한 번만 읽는다(list() 호출이 toggle 한 곳) — 위치가 바뀔 때마다 받지 않는다
  assert.equal(src.split('list()').length - 1, 1)
  assert.ok(!/useEffect\([^)]*list\(\)/.test(src))
  // 같은 굴린 자리면 같은 묶음 — 위치 프레임 동안 상태가 바뀌지 않는다
  let renders = 0
  let state = blockAt(1234)
  for (let tick = 0; tick < 300; tick++) {
    const b = blockAt(1234)
    if (b !== state) renders++
    state = b
  }
  assert.equal(renders, 0)
})

console.log(`\n${passed}개 통과`)
