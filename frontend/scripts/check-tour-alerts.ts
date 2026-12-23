// DSH-531 3D 견학 이상 알림 검사(지어낸 장비 목록). 실행: npm run test:map
import assert from 'node:assert/strict'

import { AlertTracker, MAX_CARDS, TTL_MS, visibleAlerts } from '../src/map/tour/alerts.ts'

let passed = 0
function check(name: string, fn: () => void) {
  fn()
  passed++
  console.log(`ok - ${name}`)
}

const row = (id: string, health: string, reason: string | null = null) => ({ deviceId: id, status: 'receiving', health, healthReason: reason })

check('처음 목록에서 이미 이상인 기기는 묶음 카드 하나(지금 이상 N대, 번호 순 첫 기기)', () => {
  const t = new AlertTracker()
  const out = t.update([row('V-10', 'abnormal', 'error-rate'), row('V-2', 'abnormal', 'alarm-stop'), row('V-3', 'normal')], 0)
  assert.equal(out.length, 1)
  assert.equal(out[0].summary, 2)
  assert.equal(out[0].deviceId, 'V-2')
  assert.equal(new AlertTracker().update([row('V-1', 'normal')], 0).length, 0)
})

check('정상 → 이상이 된 순간만 알림(계속 이상이면 다시 알리지 않음), 이유를 담는다', () => {
  const t = new AlertTracker()
  t.update([row('V-1', 'normal'), row('V-2', 'normal')], 0)
  let out = t.update([row('V-1', 'abnormal', 'alarm-stop'), row('V-2', 'normal')], 5000)
  assert.deepEqual(out.map((a) => [a.deviceId, a.reason]), [['V-1', 'alarm-stop']])
  out = t.update([row('V-1', 'abnormal', 'alarm-stop'), row('V-2', 'normal')], 10_000)
  assert.equal(out.length, 1, '계속 이상이면 그대로')
  // 정상으로 돌아갔다 다시 이상 — 새 카드가 옛 카드를 바꾼다
  t.update([row('V-1', 'normal')], 15_000)
  out = t.update([row('V-1', 'abnormal', 'error-rate')], 20_000)
  assert.equal(out.length, 1)
  assert.equal(out[0].reason, 'error-rate')
  // 무수신은 이상 알림이 아니다(관제 상태 silent)
  out = t.update([row('V-1', 'abnormal', 'error-rate'), { deviceId: 'V-9', status: 'silent', health: 'abnormal', healthReason: 'silent' }], 25_000)
  assert.equal(out.filter((a) => a.deviceId === 'V-9').length, 0)
})

check('TTL 뒤 사라짐 · 닫기 · 넘치면 외 N대', () => {
  const t = new AlertTracker()
  t.update([], 0)
  const many = Array.from({ length: 7 }, (_, i) => row(`V-${i + 1}`, 'abnormal', 'error-rate'))
  const out = t.update(many, 1000)
  assert.equal(out.length, 7)
  const v = visibleAlerts(out)
  assert.equal(v.shown.length, MAX_CARDS)
  assert.equal(v.shown[0].key, out[0].key)
  assert.equal(v.more, 7 - MAX_CARDS)
  assert.equal(t.dismiss(out[0].key).length, 6)
  assert.equal(t.expire(1000 + TTL_MS).length, 0)
})

check('오류: 최근 오류 로그 수가 늘면 오류 카드(늘어난 수), 같은 순간 이상이 된 기기는 이상 카드만, 줄면 알리지 않음', () => {
  const t = new AlertTracker()
  const er = (id: string, n: number, health = 'normal') => ({ deviceId: id, status: 'receiving', health, healthReason: null, recentErrors: n })
  t.update([er('V-1', 2), er('V-2', 0)], 0)
  let out = t.update([er('V-1', 5), er('V-2', 1, 'abnormal')], 5000)
  assert.deepEqual(out.map((a) => [a.kind, a.deviceId, a.count ?? null]), [['abnormal', 'V-2', null], ['error', 'V-1', 3]])
  out = t.update([er('V-1', 4), er('V-2', 1, 'abnormal')], 10_000)
  assert.equal(out.length, 2, '줄면 그대로')
  out = t.update([er('V-1', 9), er('V-2', 1, 'abnormal')], 15_000)
  assert.equal(out.filter((a) => a.kind === 'error').length, 1, '같은 기기 오류 카드는 새 카드로 바꿈')
  assert.equal(out.find((a) => a.kind === 'error')?.count, 5)
})

console.log(`\n${passed}개 통과`)
