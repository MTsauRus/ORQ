// DSH-527 부품 상태 응답 → 부품 목록 · 3D 모델 색(devices/partStatus.ts) 검사 — 지어낸 응답(실제 장비 · 로그 없음). 실행: npm run test:devices
// 부품 6개 순서 · 상태 값 · 판정 근거 문구 · 모르는 값은 확인 불가 · 기기 단위 이유 · 대응표 밖 알람 안내.
import assert from 'node:assert/strict'

import { OHT_PART_IDS } from '../src/map/oht3d/ohtParts.ts'
import { describePart } from '../src/map/position/vehicleSummary.ts'
import { alarmLabel, otherAlarmsNote, partNote, partTones, partsFromResponse, unknownParts, type DevicePartRow, type DevicePartsResponse } from '../src/devices/partStatus.ts'

let passed = 0
function check(name: string, fn: () => void) {
  fn()
  passed++
  console.log(`ok - ${name}`)
}

const AS_OF = '2030-01-01T00:10:00.000Z'
const WINDOW = 30 * 60_000
const ok = (id: string): DevicePartRow => ({ id, status: 'ok', reason: 'no-alarm', updatedAt: AS_OF, activeAlarms: [], lastAlarm: null })
const grip = { code: '9007', name: 'SAMPLE_CLAW_TIMEOUT', raisedAt: '2030-01-01T00:09:55.000Z', clearedAt: null }
const hoist = { code: '9004', name: 'SAMPLE_LIFT_FAULT', raisedAt: '2030-01-01T00:00:00.000Z', clearedAt: '2030-01-01T00:01:00.000Z' }

const res: DevicePartsResponse = {
  deviceId: 'TEST-0001', asOf: AS_OF, reason: null, recentAlarmWindowMs: WINDOW,
  otherAlarms: [{ code: '9999', name: null, raisedAt: AS_OF }],
  parts: [
    ok('drive'),
    { id: 'hoist', status: 'warn', reason: 'recent-alarm', updatedAt: hoist.clearedAt, activeAlarms: [], lastAlarm: hoist },
    { id: 'gripper', status: 'error', reason: 'alarm-active', updatedAt: grip.raisedAt, activeAlarms: [grip], lastAlarm: grip },
    ok('sensor'),
    { id: 'comm', status: 'broken', reason: 'no-alarm', activeAlarms: [] },
    // control 빠짐 · 모르는 부품 섞임
    { id: 'wheel', status: 'error', reason: 'alarm-active', activeAlarms: [] },
  ],
}

check('부품 6개를 부품 계약 순서로, 서버 상태를 그대로(모르는 상태 · 빠진 부품은 확인 불가)', () => {
  const parts = partsFromResponse(res)
  assert.deepEqual(parts.map((p) => p.id), [...OHT_PART_IDS])
  assert.deepEqual(parts.map((p) => p.tone), ['ok', 'warn', 'error', 'ok', 'unknown', 'unknown'])
  assert.equal(parts[2].updatedAt, Date.parse(grip.raisedAt))
  assert.equal(parts[5].note, '부품 상태 응답에 없음')
  assert.deepEqual(partTones(parts), { drive: 'ok', hoist: 'warn', gripper: 'error', sensor: 'ok', comm: 'unknown', control: 'unknown' })
})

check('판정 근거: 발생 중 알람(여러 건이면 외 N건) · 해제한 알람과 주의 창 · 알람 없음', () => {
  assert.match(partNote(res.parts[2], WINDOW), /^알람 9007 SAMPLE_CLAW_TIMEOUT 발생 중 · \d\d:\d\d:\d\d부터$/)
  assert.match(partNote({ ...res.parts[2], activeAlarms: [grip, { ...grip, code: '9008', name: 'SAMPLE_LIFT_NOT_READY' }] }, WINDOW), / 외 1건$/)
  assert.match(partNote(res.parts[1], WINDOW), /^알람 9004 SAMPLE_LIFT_FAULT \d\d:\d\d:\d\d 해제 · 30분 동안 주의$/)
  assert.equal(partNote(res.parts[0], WINDOW), '최근 30분 알람 없음')
  assert.equal(alarmLabel({ code: '9999', raisedAt: AS_OF }), '9999')
})

check('기기 단위로 모르면 이유를 근거로(무수신 · 5분 넘게 조용 · 판정 보류 · 실시간 기록 없음 · 모르는 이유)', () => {
  const unk = (reason: string): DevicePartRow => ({ id: 'drive', status: 'unknown', reason, activeAlarms: [] })
  assert.equal(partNote(unk('silent'), WINDOW), '무수신 — 최근 받은 로그 없음')
  assert.equal(partNote(unk('inactive'), WINDOW), '5분 넘게 받은 로그 없음')
  assert.equal(partNote(unk('hold'), WINDOW), '판정 보류 중')
  assert.equal(partNote(unk('no-live'), WINDOW), '실시간 기록 없음')
  assert.equal(partNote(unk('whatever'), WINDOW), '상태를 알 수 없음')
})

check('응답 전 · 실패: 6개 모두 확인 불가, 상세 행의 상태 확인 근거로 그 이유', () => {
  const parts = unknownParts('부품 상태를 불러오는 중')
  assert.equal(parts.length, 6)
  assert.ok(parts.every((p) => p.tone === 'unknown'))
  const rows = describePart(parts[0])
  assert.equal(rows.find((r) => r.label === '상태 확인')?.note, '부품 상태를 불러오는 중')
  const known = describePart(partsFromResponse(res)[2])
  assert.equal(known.find((r) => r.label === '현재 상태')?.value, '이상')
  assert.equal(known.find((r) => r.label === '상태 확인')?.value, '가능')
})

check('부품에 잇지 못한 열린 알람 안내(없으면 null)', () => {
  assert.equal(otherAlarmsNote(res), '부품을 정하지 못한 알람 발생 중: 9999')
  assert.equal(otherAlarmsNote({ ...res, otherAlarms: [] }), null)
  assert.equal(otherAlarmsNote(null), null)
})

console.log(`\n${passed} checks passed`)
