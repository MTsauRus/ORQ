// DSH-520 로그 조회 장비 입력 규칙(devices/deviceIdInput.ts) 검사 — 지어낸 장비 목록(실제 장비 · 로그 없음). 실행: npm run test:devices
// 번호 → 장비 ID 변환(목록 있음 · 없음) · 드롭다운 거르기(번호 변환 결과 맨 앞 · 개수 제한) · 번호 순 정렬.
import assert from 'node:assert/strict'

import { matchDevices, resolveDeviceId, sortDeviceIds } from '../src/devices/deviceIdInput.ts'

let passed = 0
function check(name: string, fn: () => void) {
  fn()
  passed++
  console.log(`ok - ${name}`)
}

const known = sortDeviceIds(['OHT-0010', 'OHT-0005', 'OHT-0015', 'OHT-0050', 'OHT-0002', 'TEST-0007', 'OHT-1005'])

check('정렬: 번호 순(문자열 순이 아님), 원본은 그대로', () => {
  const raw = ['OHT-0010', 'OHT-0002', 'OHT-0100']
  assert.deepEqual(sortDeviceIds(raw), ['OHT-0002', 'OHT-0010', 'OHT-0100'])
  assert.deepEqual(raw, ['OHT-0010', 'OHT-0002', 'OHT-0100'])
  assert.deepEqual(known, ['OHT-0002', 'OHT-0005', 'OHT-0010', 'OHT-0015', 'OHT-0050', 'OHT-1005', 'TEST-0007'])
})

check('빈칸 · 공백은 전체 장비(빈 문자열)', () => {
  assert.equal(resolveDeviceId('', known), '')
  assert.equal(resolveDeviceId('   ', known), '')
})

check('번호만: 5 · 05 · 0005 · OHT5 · oht-5 → OHT-0005', () => {
  for (const input of ['5', '05', '0005', ' 5 ', 'OHT5', 'oht-5', 'oht-0005']) assert.equal(resolveDeviceId(input, known), 'OHT-0005', input)
})

check('목록이 없어도(아직 못 받음 · 실패) 번호는 OHT- 4자리로', () => {
  assert.equal(resolveDeviceId('5', []), 'OHT-0005')
  assert.equal(resolveDeviceId('123', []), 'OHT-0123')
  assert.equal(resolveDeviceId('12345', []), 'OHT-12345')
  assert.equal(resolveDeviceId('0', []), 'OHT-0000')
})

check('OHT-번호가 목록에 없고 끝 번호가 같은 장비가 하나뿐이면 그 장비', () => {
  assert.equal(resolveDeviceId('7', known), 'TEST-0007')
  // 둘 이상이면 고르지 않고 OHT- 4자리
  assert.equal(resolveDeviceId('9', ['A-9', 'B-0009']), 'OHT-0009')
  // 4자리 · 5자리처럼 끝 번호 자리 수가 달라도 같은 수면 같다
  assert.equal(resolveDeviceId('42', ['X-00042']), 'X-00042')
})

check('번호가 아닌 입력: 대소문자만 다르면 목록의 ID, 아니면 입력 그대로', () => {
  assert.equal(resolveDeviceId('test-0007', known), 'TEST-0007')
  assert.equal(resolveDeviceId('OHT-0005', known), 'OHT-0005')
  assert.equal(resolveDeviceId(' AGV-01 ', known), 'AGV-01')
})

check('거르기: 빈 입력은 전체, 개수 제한과 전체 수', () => {
  assert.deepEqual(matchDevices(known, '', 3), { ids: ['OHT-0002', 'OHT-0005', 'OHT-0010'], total: 7 })
})

check('거르기: 번호 입력은 변환 결과가 맨 앞, 나머지는 포함하는 ID를 번호 순으로', () => {
  assert.deepEqual(matchDevices(known, '5', 10), { ids: ['OHT-0005', 'OHT-0015', 'OHT-0050', 'OHT-1005'], total: 4 })
  // 글자로는 포함되지 않아도 변환 결과는 보인다
  assert.deepEqual(matchDevices(known, 'oht-5', 10), { ids: ['OHT-0005'], total: 1 })
  assert.deepEqual(matchDevices(known, '5', 2), { ids: ['OHT-0005', 'OHT-0015'], total: 4 })
})

check('거르기: 대소문자 무시 · 맞는 것 없음', () => {
  assert.deepEqual(matchDevices(known, 'test', 10), { ids: ['TEST-0007'], total: 1 })
  assert.deepEqual(matchDevices(known, '999', 10), { ids: [], total: 0 })
})

check('5,000대에서 거르기 50ms 이내', () => {
  const many = sortDeviceIds(Array.from({ length: 5000 }, (_, i) => `OHT-${String(i + 1).padStart(4, '0')}`))
  const t0 = performance.now()
  for (const q of ['', '5', '12', 'oht-4999', 'zzz']) matchDevices(many, q, 200)
  const ms = performance.now() - t0
  assert.ok(ms < 50, `${ms.toFixed(1)}ms`)
  assert.equal(matchDevices(many, '5', 200).ids[0], 'OHT-0005')
  assert.equal(matchDevices(many, '5', 200).ids.length, 200)
})

console.log(`\n${passed} passed`)
