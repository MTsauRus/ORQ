// DSH-526 로그 조회 개편의 화면 없는 규칙 검사(src/pages/logExplorer/logQuery.ts · logStats.ts).
// 지어낸 장비 · 시각만 쓴다(실제 로그 없음). 실행: node scripts/check-log-explorer.ts
import assert from 'node:assert/strict'

import type { StoredLog } from '../src/api.ts'
import {
  EMPTY_DRAFT, MAX_DEVICES, PAGE_SIZE, advancedCount, appendRows, buildSearchRequest, chipsOf, dataCondition, draftChanged,
  RANGE_PRESETS, groupByDevice, presetIndex, resolveRange, validateDraft, type AppliedSearch, type SearchDraft,
} from '../src/pages/logExplorer/logQuery.ts'
import { autoBucketMs, parseStats, statsError, statsMode, statsRequest, statsRetryable } from '../src/pages/logExplorer/logStats.ts'
import { mockStats } from '../src/pages/logExplorer/logStatsMock.ts'
import { ApiError } from '../src/api.ts'

let passed = 0
function check(name: string, fn: () => void) {
  fn()
  passed++
  console.log(`ok - ${name}`)
}

const NOW = Date.parse('2030-01-01T12:00:30.500Z')
const applied = (d: Partial<SearchDraft> = {}): AppliedSearch => {
  const draft = { ...EMPTY_DRAFT, ...d }
  const r = resolveRange(draft, NOW)
  assert.ok(r)
  return { draft, ...r }
}
let n = 0
const row = (deviceId: string, t: string, level = 'INFO', isError = 0): StoredLog => {
  n++
  return {
    deviceId, source: `${deviceId}/x/MAIN_A/f.jsonl`, offset: n, logFamily: 'x', logType: 'MAIN_A', eventTime: t, eventTimeSource: 'raw',
    level, eventGroup: 'SEQ', eventName: 'STEP', parseStatus: 'VALID', parseError: '', collectedAt: t, receivedAt: t, storedAt: t,
    searchText: 'fake', noiseClass: 'none', canonical: { is_error: isError } as unknown as StoredLog['canonical'],
  }
}

check('기간 프리셋: 누른 시각(초 단위)부터 거꾸로, 직접 입력은 그대로', () => {
  assert.deepEqual(resolveRange({ ...EMPTY_DRAFT, preset: '15m' }, NOW), { fromIso: '2030-01-01T11:45:30Z', toIso: '2030-01-01T12:00:30Z' })
  assert.deepEqual(resolveRange({ ...EMPTY_DRAFT, preset: '24h' }, NOW)?.fromIso, '2029-12-31T12:00:30Z')
  assert.equal(resolveRange({ ...EMPTY_DRAFT, preset: 'custom' }, NOW), null)
})

check('기본 조건: 기간 · noise(exclude) · limit 100만, 빈 배열은 보내지 않음', () => {
  assert.deepEqual(buildSearchRequest(applied()), { from: '2030-01-01T11:00:30Z', to: '2030-01-01T12:00:30Z', limit: PAGE_SIZE, noise: 'exclude' })
})

check('모든 상세 조건이 서버 계약 필드 이름 · 자료형으로', () => {
  const req = buildSearchRequest(applied({
    devices: ['OHT-EX-1', 'OHT-EX-2'], levels: ['WARN', 'ERROR'], text: ' GRIP ', groups: ['ALM'], types: ['ALM/ALARM'], loggers: ['SIDEA'],
    carrier: { value: 'CST-EX', match: 'prefix' }, port: { value: 'P-EX', match: 'exact' }, alarmCode: '1001', method: 'Load', node: '-7',
    message: 'TIMEOUT', data: [{ path: 'speed', op: '>=', kind: 'number', value: '1.5' }, { path: 'phase', op: '=', kind: 'string', value: 'end' }, { path: 'ok', op: '!=', kind: 'boolean', value: 'false' }],
    onlyErrors: true, noise: 'only',
  }), { event_time: '2030-01-01T11:59:00Z', device_id: 'OHT-EX-1', source: 's', offset: 3 })
  assert.deepEqual(req, {
    from: '2030-01-01T11:00:30Z', to: '2030-01-01T12:00:30Z', limit: 100,
    device_ids: ['OHT-EX-1', 'OHT-EX-2'], levels: ['WARN', 'ERROR'], text: 'GRIP', groups: ['ALM'], types: ['ALM/ALARM'], loggers: ['SIDEA'],
    carrier_id: { value: 'CST-EX', match: 'prefix' }, port_id: { value: 'P-EX', match: 'exact' }, alarm_code: 1001, method: 'Load', node: -7,
    message: 'TIMEOUT', data: [{ path: 'speed', op: '>=', value: 1.5 }, { path: 'phase', op: '=', value: 'end' }, { path: 'ok', op: '!=', value: false }],
    only_errors: true, noise: 'only', cursor: { event_time: '2030-01-01T11:59:00Z', device_id: 'OHT-EX-1', source: 's', offset: 3 },
  })
})

check('조회 기간 슬라이더: 칸 10개(5분~7일, 짧은 순), 프리셋은 그 칸, 직접 설정은 길이가 가장 가까운 칸, 모르면 1시간', () => {
  assert.equal(RANGE_PRESETS.length, 10)
  assert.equal(RANGE_PRESETS[0].ms, 5 * 60_000)
  assert.equal(RANGE_PRESETS.at(-1)!.ms, 7 * 24 * 3_600_000)
  for (let i = 1; i < RANGE_PRESETS.length; i++) assert.ok(RANGE_PRESETS[i].ms > RANGE_PRESETS[i - 1].ms)
  const idx = (v: string) => RANGE_PRESETS.findIndex((p) => p.value === v)
  assert.equal(presetIndex({ preset: '24h', customFrom: '', customTo: '' }), idx('24h'))
  const custom = (f: string, t: string) => presetIndex({ preset: 'custom', customFrom: f, customTo: t })
  assert.equal(custom('2030-01-01T00:00:00', '2030-01-01T02:00:00'), idx('3h'), '2시간은 비율로 3시간이 더 가깝다')
  assert.equal(custom('2030-01-01T00:00:00', '2030-01-03T00:00:00'), idx('3d'))
  assert.equal(custom('2030-01-01T00:00:00', '2030-01-01T00:20:00'), idx('15m'))
  assert.equal(custom('', ''), idx('1h'))
})

check('검증: 7일 초과 · 끝≤시작 · 장비 101대 · 형식 · 정수 · data 규칙', () => {
  const custom = (f: string, t: string) => ({ ...EMPTY_DRAFT, preset: 'custom' as const, customFrom: f, customTo: t })
  assert.match(validateDraft(custom('2030-01-01T00:00:00', '2030-01-08T00:00:01'), NOW).join(), /최대 7일/)
  assert.match(validateDraft(custom('2030-01-01T01:00:00', '2030-01-01T01:00:00'), NOW).join(), /늦어야/)
  assert.deepEqual(validateDraft(custom('2030-01-01T00:00:00', '2030-01-08T00:00:00'), NOW), [])
  assert.match(validateDraft({ ...EMPTY_DRAFT, devices: Array.from({ length: MAX_DEVICES + 1 }, (_, i) => `OHT-EX-${i}`) }, NOW).join(), /최대 100대/)
  assert.match(validateDraft({ ...EMPTY_DRAFT, devices: ['bad id'] }, NOW).join(), /형식/)
  assert.match(validateDraft({ ...EMPTY_DRAFT, node: '1.5' }, NOW).join(), /Node/)
  assert.match(validateDraft({ ...EMPTY_DRAFT, alarmCode: '9999999999' }, NOW).join(), /Alarm/)
  assert.equal(typeof dataCondition({ path: 'a.b', op: '>', kind: 'string', value: 'x' }), 'string')
  assert.equal(typeof dataCondition({ path: '1bad', op: '=', kind: 'number', value: '1' }), 'string')
  assert.deepEqual(dataCondition({ path: 'a.b', op: '<', kind: 'number', value: '3' }), { path: 'a.b', op: '<', value: 3 })
  assert.match(validateDraft({ ...EMPTY_DRAFT, text: 'x'.repeat(257) }, NOW).join(), /1~256자/)
})

check('칩: 기본값은 칩 없음 · 하나 빼면 그 조건만 사라짐 · 기간 칩은 뺄 수 없음', () => {
  const a = applied({ devices: ['OHT-EX-1', 'OHT-EX-2'], levels: ['ERROR'], onlyErrors: true, track: 'failed', data: [{ path: 'speed', op: '>', kind: 'number', value: '1' }] })
  const chips = chipsOf(a, '기간')
  assert.equal(chips[0].without, null)
  assert.deepEqual(chips.map((c) => c.key), ['range', 'track', 'dev:OHT-EX-1', 'dev:OHT-EX-2', 'lv:ERROR', 'data:0', 'errors'])
  const dev = chips.find((c) => c.key === 'dev:OHT-EX-1')!.without!
  assert.deepEqual(dev.devices, ['OHT-EX-2'])
  assert.equal(dev.onlyErrors, true)
  assert.equal(chips.find((c) => c.key === 'track')!.without!.track, 'stored')
  assert.equal(chipsOf(applied(), '기간').length, 1)
})

check('편집 중 변경 감지 · 상세 검색 개수', () => {
  const a = applied()
  assert.equal(draftChanged(a.draft, a), false)
  assert.equal(draftChanged({ ...a.draft, text: 'x' }, a), true)
  assert.equal(draftChanged(a.draft, null), false)
  assert.equal(advancedCount({ ...EMPTY_DRAFT, groups: ['ALM'], noise: 'include', track: 'failed', data: [{ path: 'a', op: '=', kind: 'number', value: '1' }] }), 4)
})

check('더 보기: 뒤에 붙이고 같은 identity는 다시 넣지 않음(서버 순서 유지)', () => {
  const a = row('OHT-EX-1', '2030-01-01T11:59:00Z')
  const b = row('OHT-EX-2', '2030-01-01T11:58:00Z')
  const c = row('OHT-EX-1', '2030-01-01T11:57:00Z')
  const r = appendRows([a, b], [b, c])
  assert.deepEqual(r.rows.map((x) => x.offset), [a.offset, b.offset, c.offset])
  assert.equal(r.duplicates, 1)
})

check('장비별 묶기: 최근 순 · ID 순 · 집계 순(집계에만 있는 장비는 빈 묶음)', () => {
  const rows = [row('OHT-EX-10', 't3'), row('OHT-EX-2', 't2'), row('OHT-EX-10', 't1')]
  assert.deepEqual(groupByDevice(rows, 'recent', null).map((g) => [g.deviceId, g.rows.length]), [['OHT-EX-10', 2], ['OHT-EX-2', 1]])
  assert.deepEqual(groupByDevice(rows, 'id', null).map((g) => g.deviceId), ['OHT-EX-2', 'OHT-EX-10'])
  assert.deepEqual(groupByDevice(rows, 'errors', null).map((g) => g.deviceId), ['OHT-EX-10', 'OHT-EX-2'])
  const s = groupByDevice(rows, 'errors', ['OHT-EX-9', 'OHT-EX-2'])
  assert.deepEqual(s.map((g) => [g.deviceId, g.rows.length]), [['OHT-EX-9', 0], ['OHT-EX-2', 1], ['OHT-EX-10', 2]])
})

check('로그 조회 화면 집계 모드: 기본 off(집계는 로그 추이 화면), mock은 개발 서버에서만', () => {
  assert.equal(statsMode(undefined, true), 'off')
  assert.equal(statsMode(undefined, false), 'off')
  assert.equal(statsMode('off', false), 'off')
  assert.equal(statsMode('mock', false), 'off')
  assert.equal(statsMode('mock', true), 'mock')
  assert.equal(statsMode('on', false), 'on')
})

check('집계 요청 = 검색 요청 − cursor · limit + bucket', () => {
  const s = buildSearchRequest(applied({ levels: ['ERROR'] }), { event_time: 'x', device_id: 'd', source: 's', offset: 1 })
  assert.deepEqual(statsRequest(s), { from: s.from, to: s.to, levels: ['ERROR'], noise: 'exclude', bucket: 'auto' })
  assert.equal(autoBucketMs(3_600_000), 60_000)
  assert.equal(autoBucketMs(6 * 3_600_000), 300_000)
  assert.equal(autoBucketMs(24 * 3_600_000), 900_000)
  assert.equal(autoBucketMs(7 * 24 * 3_600_000), 3_600_000)
})

check('집계 응답 검증: 정상 · 실패 트랙, 합계 불일치 · 모양 다름은 던짐', () => {
  const ok = {
    from: 'f', to: 't', computed_at: '2030-01-01T12:00:31Z', bucket_ms: 60000, total: 3, errors: 1,
    devices: [{ device_id: 'OHT-EX-1', total: 3, errors: 1, last_error_at: '2030-01-01T11:59:00Z' }],
    buckets: [{ start: 'a', end: 'b', total: 2, errors: 1 }, { start: 'b', end: 'c', total: 1, errors: 0 }],
  }
  const p = parseStats(ok, 'stored')
  assert.equal(p.total, 3)
  assert.equal(p.errors, 1)
  assert.equal(p.mock, false)
  assert.throws(() => parseStats({ ...ok, total: 4 }, 'stored'), /합계/)
  assert.throws(() => parseStats({ ...ok, errors: undefined }, 'stored'), /errors/)
  const f = parseStats({ from: 'f', to: 't', computed_at: 'c', bucket_ms: 1, total: 2, devices: [{ device_id: 'd', total: 2 }], buckets: [{ start: 'a', end: 'b', total: 2 }], reasons: [{ failure_reason: 'INVALID_TIME', total: 2 }] }, 'failed')
  assert.equal(f.errors, undefined)
  assert.deepEqual(f.reasons, [{ reason: 'INVALID_TIME', total: 2 }])
})

check('집계 오류 → 화면 상태(시간 초과 · 메모리 · 바쁨 · 기타)', () => {
  assert.equal(statsError(new ApiError(504, 'STATS_TIMEOUT', '')).reason, 'timeout')
  assert.equal(statsError(new ApiError(503, 'STATS_MEMORY_LIMIT', '')).reason, 'memory')
  assert.equal(statsError(new ApiError(503, 'STATS_BUSY', '')).reason, 'busy')
  assert.equal(statsError(new ApiError(404, 'HTTP_404', '')).reason, 'unsupported')
  assert.equal(statsError(new ApiError(503, 'STORE_UNAVAILABLE', '')).reason, 'other')
  // 결정 0055: STATS_CONFLICT는 서버에서 없어졌다. 옛 서버가 보내도 일반 오류로 보인다
  assert.equal(statsError(new ApiError(503, 'STATS_CONFLICT', '')).reason, 'other')
  assert.equal(statsRetryable('unsupported'), false)
  assert.equal(statsRetryable('busy'), true)
  assert.equal(statsError(new Error('x')).reason, 'other')
})

check('mock: 합계가 맞고 mock 표시가 붙음, 실패 트랙에는 errors 없음', () => {
  const s = mockStats(buildSearchRequest(applied()), 'stored')
  assert.equal(s.mock, true)
  assert.equal(s.devices.reduce((a, d) => a + d.total, 0), s.total)
  assert.equal(s.buckets.reduce((a, b) => a + b.total, 0), s.total)
  assert.equal(s.devices.reduce((a, d) => a + (d.errors ?? 0), 0), s.errors)
  // 11:00:30~12:00:30은 epoch 1분 칸 기준 앞 · 뒤가 잘린 부분 칸을 포함해 61칸(계약 §2)
  assert.equal(s.buckets.length, 61)
  assert.equal(s.buckets[0].start, '2030-01-01T11:00:30.000Z')
  assert.equal(s.buckets.at(-1)?.end, '2030-01-01T12:00:30.000Z')
  const f = mockStats(buildSearchRequest(applied({ track: 'failed' })), 'failed')
  assert.equal(f.errors, undefined)
  assert.equal(f.reasons?.reduce((a, r) => a + r.total, 0), f.total)
})

console.log(`\n${passed} checks passed`)
