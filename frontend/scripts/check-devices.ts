// DSH-505 기기 상태 표 규칙(devices/deviceList.ts) 검사 — 지어낸 장비 목록(실제 장비 · 로그 없음). 실행: npm run test:devices
// 거르기(상태 · ID 검색) · 정렬(상태 우선순위 · 최근 수신 · 오류 수, 같으면 ID) · 페이지(범위 밖 보정) · 상단 바 관제 상태 칸 · 경과 표시 · 5,000대 반응 시간.
import assert from 'node:assert/strict'

import { CONTROL_STYLE, controlCounts, controlIds, controlOf, controlStates, mapControls } from '../src/devices/controlState.ts'
import { DEFAULT_DEVICE_QUERY, healthCells, listDevices, sinceLabel, type DeviceRow, type DeviceStatus, type DevicesSummary } from '../src/devices/deviceList.ts'

let passed = 0
function check(name: string, fn: () => void) {
  fn()
  passed++
  console.log(`ok - ${name}`)
}

const AS_OF = '2030-01-01T00:10:00.000Z'
const at = (secAgo: number) => new Date(Date.parse(AS_OF) - secAgo * 1000).toISOString()

function row(id: string, status: DeviceStatus, secAgo: number | null, errors = 0): DeviceRow {
  return { deviceId: id, status, lastReceivedAt: secAgo === null ? null : at(secAgo), lastEventAt: null, lastStoredAt: null, recentErrors: errors }
}

const rows: DeviceRow[] = [
  row('TEST-0003', 'receiving', 1),
  row('TEST-0001', 'silent', 40),
  row('TEST-0010', 'error', 2, 5),
  row('TEST-0002', 'receiving', 3, 0),
  row('TEST-0004', 'unknown', null),
  row('TEST-0005', 'error', 1, 1),
]

check('기본 정렬: 볼 일이 많은 상태부터(무수신 → 이상 → 미확인 → 수신 중), 같은 상태는 ID 순', () => {
  const r = listDevices(rows, DEFAULT_DEVICE_QUERY)
  assert.deepEqual(r.rows.map((d) => d.deviceId), ['TEST-0001', 'TEST-0005', 'TEST-0010', 'TEST-0004', 'TEST-0002', 'TEST-0003'])
  assert.equal(r.matched, 6)
  assert.equal(r.pages, 1)
})

check('거르기: 상태 · ID 부분 일치(대소문자 · 앞뒤 공백 무시), 원본 배열은 바꾸지 않음', () => {
  const before = rows.map((d) => d.deviceId)
  assert.deepEqual(listDevices(rows, { ...DEFAULT_DEVICE_QUERY, status: 'error' }).rows.map((d) => d.deviceId), ['TEST-0005', 'TEST-0010'])
  assert.deepEqual(listDevices(rows, { ...DEFAULT_DEVICE_QUERY, search: '  001 ' }).rows.map((d) => d.deviceId), ['TEST-0001', 'TEST-0010'])
  assert.deepEqual(listDevices(rows, { ...DEFAULT_DEVICE_QUERY, search: 'test-001' }).rows.map((d) => d.deviceId), ['TEST-0010'])
  // DSH-524 운행 상태 필터: ids 에 든 장비만(정렬 · 쪽 나누기는 그대로)
  assert.deepEqual(listDevices(rows, { ...DEFAULT_DEVICE_QUERY, ids: new Set(['TEST-0010', 'TEST-0001']) }).rows.map((d) => d.deviceId).sort(), ['TEST-0001', 'TEST-0010'])
  assert.equal(listDevices(rows, { ...DEFAULT_DEVICE_QUERY, ids: new Set() }).matched, 0)
  assert.equal(listDevices(rows, { ...DEFAULT_DEVICE_QUERY, search: 'zzz' }).matched, 0)
  assert.deepEqual(rows.map((d) => d.deviceId), before)
})

check('정렬: 최근 수신(기록 없음은 가장 오래된 쪽) · 오류 수 · 내림차순', () => {
  const recv = listDevices(rows, { ...DEFAULT_DEVICE_QUERY, sort: 'lastReceivedAt', desc: true }).rows.map((d) => d.deviceId)
  assert.deepEqual(recv, ['TEST-0003', 'TEST-0005', 'TEST-0010', 'TEST-0002', 'TEST-0001', 'TEST-0004'])
  const errs = listDevices(rows, { ...DEFAULT_DEVICE_QUERY, sort: 'recentErrors', desc: true }).rows.map((d) => d.deviceId)
  assert.deepEqual(errs.slice(0, 2), ['TEST-0010', 'TEST-0005'])
  assert.deepEqual(errs.slice(2), ['TEST-0001', 'TEST-0002', 'TEST-0003', 'TEST-0004'], '같은 값은 ID 오름차순(방향과 무관)')
})

check('페이지: 크기대로 자르고, 범위 밖 페이지는 마지막 · 첫 페이지로 보정, 빈 목록은 1쪽', () => {
  const q = { ...DEFAULT_DEVICE_QUERY, sort: 'deviceId' as const, pageSize: 4 }
  assert.deepEqual(listDevices(rows, { ...q, page: 1 }).rows.map((d) => d.deviceId), ['TEST-0005', 'TEST-0010'])
  const over = listDevices(rows, { ...q, page: 9 })
  assert.equal(over.page, 1)
  assert.equal(listDevices(rows, { ...q, page: -3 }).page, 0)
  assert.deepEqual(listDevices([], q), { rows: [], matched: 0, page: 0, pages: 1 })
})

check('관제 상태(DSH-524): 무수신 = 이유 silent · 수신 상태 silent, 이상 = 그 밖의 abnormal, 구간 대기 = sectionWait, 정상 = 나머지, 모르면 빠짐', () => {
  const rows: DeviceRow[] = [
    { ...row('A', 'receiving', 1), health: 'abnormal', healthReason: 'alarm-stop' },
    { ...row('B', 'silent', 20), health: 'abnormal', healthReason: 'silent' },
    { ...row('C', 'receiving', 1), health: 'idle', healthReason: 'section-wait', sectionWait: true },
    { ...row('D', 'error', 1), health: 'caution', healthReason: 'repeat-alarm' },
    { ...row('E', 'hold', 1), health: null },
    row('F', 'receiving', 1),
  ]
  assert.deepEqual(rows.map(controlOf), ['abnormal', 'silent', 'waiting', 'normal', null, null])
  assert.deepEqual([...controlIds(rows, 'abnormal')], ['A'])
  assert.deepEqual([...controlIds(rows, 'silent')], ['B'])
  assert.deepEqual([...controlIds(rows, 'normal')], ['D'])
  assert.deepEqual([...controlIds(rows, 'waiting')], ['C'])
  assert.deepEqual([...controlStates(rows)], [['A', 'abnormal'], ['B', 'silent'], ['C', 'waiting'], ['D', 'normal']])
  // FIX-1112 지도용: 목록에 있는 장비는 판정이 없어도(보류 · 미확인) unknown 으로 들어간다 — 목록에 없는 장비만 지도에서 빠지게
  assert.deepEqual([...mapControls(rows)], [['A', 'abnormal'], ['B', 'silent'], ['C', 'waiting'], ['D', 'normal'], ['E', 'unknown'], ['F', 'unknown']])
  assert.equal(mapControls(rows).size, rows.length)
})

check('상단 바 관제 상태(DSH-524): 이상 · 정상 · 구간 대기 · 무수신 순서, 건수는 서버 요약에서(무수신 = 수신 상태 silent, 이상 = abnormal − 무수신, 정상 = 나머지 − 구간 대기), 색은 지도와 같음, 판정 보류 · 옛 서버면 모름', () => {
  const base: DevicesSummary = {
    asOf: AS_OF, receiptSource: 'live', liveFallback: false, judgement: 'ok', storeDelayed: false, storeLagMs: 0,
    counts: { total: 10, receiving: 8, silent: 1, error: 0, unknown: 1, hold: 0 },
    health: { abnormal: 3, caution: 1, idle: 2, normal: 3 },
    sectionWait: 2,
    thresholds: { silentMs: 15_000, storeLagHoldMs: 30_000, errorWindowMs: 900_000, storeWindowMs: 300_000, alarmWindowMs: 3_600_000, repeatAlarms: 3, readyIdleAfterMs: 8_000, errorRateWindowMs: 30_000, errorRate: 0.002, errorRateMinLines: 100 },
  }
  assert.deepEqual(controlCounts(base), { abnormal: 2, normal: 4, waiting: 2, silent: 1 })
  const cells = healthCells(base)
  assert.deepEqual(cells.map((c) => [c.label, c.count]), [['이상', 2], ['주행', 4], ['구간 대기', 2], ['무수신', 1]])
  assert.deepEqual(cells.map((c) => c.color), [CONTROL_STYLE.abnormal.color, CONTROL_STYLE.normal.color, CONTROL_STYLE.waiting.color, CONTROL_STYLE.silent.color])
  // 구간 대기 건수를 주지 않는 서버: 구간 대기만 모르고 그 장비는 정상에
  assert.deepEqual(controlCounts({ ...base, sectionWait: undefined }), { abnormal: 2, normal: 6, waiting: null, silent: 1 })
  assert.match(cells[0].rule, /알람 정지/)
  assert.match(cells[0].rule, /30초 안 ERROR 줄 0\.2% 이상\(100줄 넘게/)
  assert.match(cells[3].rule, /15초 넘게/)
  assert.deepEqual(healthCells({ ...base, judgement: 'hold' }).map((c) => c.count), [null, null, null, null])
  const old = healthCells({ ...base, health: undefined, thresholds: undefined })
  assert.deepEqual(old.map((c) => c.count), [null, null, null, null])
  assert.doesNotMatch(old[0].rule, /ERROR/, '옛 서버는 오류 비율을 판정하지 않음')
  assert.match(old[3].rule, /10초 넘게/)
  assert.deepEqual(healthCells(null).map((c) => c.count), [null, null, null, null])
  assert.equal(new Set(Object.values(CONTROL_STYLE).map((x) => x.color)).size, 5, '다섯 색이 모두 다름')
})

check('경과 표시: 초 · 분 · 시간, 없으면 —, 미래 시각은 0초', () => {
  assert.equal(sinceLabel(AS_OF, at(3)), '3초 전')
  assert.equal(sinceLabel(AS_OF, at(125)), '2분 5초 전')
  assert.equal(sinceLabel(AS_OF, at(3_840)), '1시간 4분 전')
  assert.equal(sinceLabel(AS_OF, null), '—')
  assert.equal(sinceLabel(AS_OF, at(-5)), '0초 전')
})

check('5,000대: 검색 · 정렬 · 페이지 한 번이 화면 조작 목표(100 ms) 안', () => {
  const statuses: DeviceStatus[] = ['receiving', 'receiving', 'receiving', 'silent', 'error', 'unknown']
  const big = Array.from({ length: 5000 }, (_, i) => row(`TEST-${String(i).padStart(4, '0')}`, statuses[i % statuses.length], (i * 7) % 600, i % 11 === 0 ? i % 5 : 0))
  const ms: number[] = []
  for (const q of [
    DEFAULT_DEVICE_QUERY,
    { ...DEFAULT_DEVICE_QUERY, sort: 'lastReceivedAt' as const, desc: true, page: 40 },
    { ...DEFAULT_DEVICE_QUERY, search: '12', status: 'receiving' as const },
    { ...DEFAULT_DEVICE_QUERY, sort: 'recentErrors' as const, desc: true },
  ]) {
    for (let k = 0; k < 5; k++) {
      const t0 = performance.now()
      const r = listDevices(big, q)
      ms.push(performance.now() - t0)
      assert.ok(r.rows.length <= 50)
    }
  }
  ms.sort((a, b) => a - b)
  const p95 = ms[Math.floor(ms.length * 0.95)]
  console.log(`   5,000대 조작 ${ms.length}회: 중앙값 ${ms[ms.length >> 1].toFixed(1)} ms · p95 ${p95.toFixed(1)} ms`)
  assert.ok(p95 < 100, `p95 ${p95.toFixed(1)} ms`)
})

console.log(`\n${passed}개 통과`)
