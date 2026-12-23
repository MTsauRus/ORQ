// DSH-531 3D 견학 기기 번호 검색 검사(지어낸 ID). 실행: npm run test:map
import assert from 'node:assert/strict'

import { searchIds } from '../src/map/tour/vehicleSearch.ts'

let passed = 0
function check(name: string, fn: () => void) {
  fn()
  passed++
  console.log(`ok - ${name}`)
}

const ids = ['V-0012', 'V-0120', 'V-1200', 'V-0001', 'V-0002', 'X-0012', 'V-0012']

check('ID 앞부분(대소문자 없이) · 번호 순 · 중복 제거 · 빈 검색은 빈 목록', () => {
  assert.deepEqual(searchIds(ids, 'v-000'), ['V-0001', 'V-0002'])
  assert.deepEqual(searchIds(ids, 'x'), ['X-0012'])
  assert.deepEqual(searchIds(ids, '  '), [])
})

check('숫자만: 숫자 부분 앞부분(앞 0 무시), 정확히 같은 ID 는 맨 위, 상한', () => {
  assert.deepEqual(searchIds(ids, '12'), ['V-0012', 'V-0120', 'V-1200', 'X-0012'])
  assert.deepEqual(searchIds(ids, '0012'), ['V-0012', 'V-0120', 'V-1200', 'X-0012'])
  assert.deepEqual(searchIds(ids, 'V-0120'), ['V-0120'])
  assert.equal(searchIds(ids, '1', 2).length, 2)
})

console.log(`\n${passed}개 통과`)
