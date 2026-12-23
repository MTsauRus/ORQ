// DSH-503 분류 조건 → 검색 요청 필드, 앞뒤 로그 응답 검증 · 이어 붙이기 · 기준 옮기기(src/pages/logFilters.ts) 검사.
// 지어낸 장비 · 시각만 쓴다(실제 로그 없음). 실행: npm run test:logs
import assert from 'node:assert/strict'

import { levelTone } from '../src/logLevel.ts'

import {
  EMPTY_FILTERS, GROUPS, LEVELS, LOGGERS, activeCount, describeFilters, edgeOf, errorFilters, extendContext, filterRequest,
  parseContext, popAnchor, pushAnchor, toggle, warnIncluded, type ContextItem, type ContextView, type LogFilters,
} from '../src/pages/logFilters.ts'

let passed = 0
function check(name: string, fn: () => void) {
  fn()
  passed++
  console.log(`ok - ${name}`)
}

check('분류 목록: 로그 종류 9 · 레벨 5 · 그룹 10, 겹침 없음', () => {
  assert.equal(new Set(LOGGERS).size, 9)
  assert.equal(new Set(LEVELS).size, 5)
  assert.equal(new Set(GROUPS.map((g) => g.code)).size, 10)
})

check('고른 것이 없으면 요청에 필드를 넣지 않음(서버는 빈 배열을 400으로 거절)', () => {
  assert.deepEqual(filterRequest(EMPTY_FILTERS), {})
  assert.equal(activeCount(EMPTY_FILTERS), 0)
  assert.equal(describeFilters(EMPTY_FILTERS), '')
})

check('고른 종류만 요청 필드로, 오류만은 true일 때만', () => {
  const f = { loggers: ['SIDEA' as const, 'MAIN_A' as const], levels: [], groups: ['ALM' as const], onlyErrors: true }
  assert.deepEqual(filterRequest(f), { loggers: ['SIDEA', 'MAIN_A'], groups: ['ALM'], only_errors: true })
  assert.equal(activeCount(f), 4)
  assert.equal(describeFilters(f), '종류 SIDEA·MAIN_A · 그룹 ALM · 오류만')
})

check('요청 배열은 상태 배열과 분리(요청 뒤 상태를 바꿔도 보낸 값이 안 바뀜)', () => {
  const f: LogFilters = { ...EMPTY_FILTERS, levels: ['ERROR'] }
  const req = filterRequest(f)
  f.levels.push('WARN')
  assert.deepEqual(req.levels, ['ERROR'])
})

check('토글: 넣고 빼기, 순서는 기준 목록 순서', () => {
  let l = toggle([], 'ERROR', LEVELS)
  l = toggle(l, 'DEBUG', LEVELS)
  assert.deepEqual(l, ['DEBUG', 'ERROR'])
  assert.deepEqual(toggle(l, 'DEBUG', LEVELS), ['ERROR'])
})

const t0 = Date.parse('2030-01-01T00:00:00.000Z')
function it(sec: number, offset = sec * 100, source = 'run-x/TEST-0001/MainLogger/SIDEA/f.jsonl'): ContextItem {
  return {
    deviceId: 'TEST-0001', source, offset, eventTime: new Date(t0 + sec * 1000).toISOString(), eventTimeSource: 'raw',
    logFamily: 'MainLogger', logType: 'SIDEA', level: 'INFO', eventGroup: 'SEQ', eventName: 'PHASE_SHIFT',
    parseStatus: 'VALID', parseError: '', summary: `s${sec}`,
  }
}
const wire = (v: ContextView) => JSON.parse(JSON.stringify(v)) as unknown

check('응답 검증: 서버 모양 그대로 읽음, null 문자열 필드는 빈 값', () => {
  const raw = wire({ anchor: it(5), before: [it(3), it(4)], after: [it(6)], moreBefore: true, moreAfter: false }) as Record<string, unknown>
  ;(raw.anchor as Record<string, unknown>).parseError = null
  const v = parseContext(raw)
  assert.equal(v.anchor.parseError, '')
  assert.deepEqual(v.before.map((r) => r.summary), ['s3', 's4'])
  assert.equal(v.moreBefore, true)
  assert.equal(v.moreAfter, false)
})

check('응답 검증: 모양이 다르면 던짐(빈 목록으로 바꾸지 않음)', () => {
  assert.throws(() => parseContext(null))
  assert.throws(() => parseContext({ anchor: it(1), before: null, after: [] }))
  assert.throws(() => parseContext({ anchor: { ...it(1), offset: '3' }, before: [], after: [] }))
  assert.throws(() => parseContext({ anchor: { ...it(1), deviceId: null }, before: [], after: [] }))
})

const base: ContextView = { anchor: it(10), before: [it(8), it(9)], after: [it(11), it(12)], moreBefore: true, moreAfter: true }

check('더 불러올 기준: 앞은 가장 앞 줄, 뒤는 가장 뒤 줄(없으면 기준 줄)', () => {
  assert.equal(edgeOf(base, 'before').summary, 's8')
  assert.equal(edgeOf(base, 'after').summary, 's12')
  const lone: ContextView = { anchor: it(1), before: [], after: [], moreBefore: true, moreAfter: true }
  assert.equal(edgeOf(lone, 'before').summary, 's1')
  assert.equal(edgeOf(lone, 'after').summary, 's1')
})

check('앞 이어 붙이기: 겹치는 줄은 빼고 앞에 붙임, more는 새 응답을 따름', () => {
  // 서버가 기준 줄(8)을 포함하지 않지만, 같은 줄이 섞여 와도 한 번만 남아야 한다
  const more: ContextView = { anchor: it(8), before: [it(6), it(7), it(8)], after: [it(9)], moreBefore: false, moreAfter: true }
  const v = extendContext(base, more, 'before')
  assert.deepEqual(v.before.map((r) => r.summary), ['s6', 's7', 's8', 's9'])
  assert.deepEqual(v.after.map((r) => r.summary), ['s11', 's12'])
  assert.equal(v.moreBefore, false)
  assert.equal(v.moreAfter, true)
})

check('뒤 이어 붙이기: 같은 시각 다른 줄(파일 · offset 다름)은 둘 다 남음', () => {
  const sameTime = it(13, 1300, 'run-x/TEST-0001/MainLogger/MAIN_A/g.jsonl')
  const more: ContextView = { anchor: it(12), before: [], after: [it(12), it(13), sameTime], moreBefore: true, moreAfter: false }
  const v = extendContext(base, more, 'after')
  assert.deepEqual(v.after.map((r) => `${r.summary}@${r.source.split('/')[3]}`), ['s11@SIDEA', 's12@SIDEA', 's13@SIDEA', 's13@MAIN_A'])
  assert.equal(v.moreAfter, false)
  assert.equal(v.moreBefore, true)
})

check('기준 옮기기: 다른 줄은 뒤에 쌓고, 지금 기준과 같은 줄은 그대로(요청 안 늘림)', () => {
  const first = [{ deviceId: 'TEST-0001', source: 'a.jsonl', offset: 10 }]
  const moved = pushAnchor(first, it(12))
  assert.deepEqual(moved.map((a) => a.offset), [10, 1200])
  assert.deepEqual(Object.keys(moved[1]).sort(), ['deviceId', 'offset', 'source'])
  assert.deepEqual(pushAnchor(moved, it(12)).map((a) => a.offset), [10, 1200])
  assert.equal(first.length, 1)
})

check('기준 되돌리기: 바로 전 기준으로, 처음 고른 줄은 남김', () => {
  const trail = [{ deviceId: 'TEST-0001', source: 'a.jsonl', offset: 10 }, it(12), it(13)]
  assert.deepEqual(popAnchor(trail).map((a) => a.offset), [10, 1200])
  assert.deepEqual(popAnchor(popAnchor(popAnchor(trail))).map((a) => a.offset), [10])
  assert.equal(trail.length, 3)
})

check('오류 모아보기(DSH-522): ERROR · FATAL 레벨 조건, 경고 포함이면 WARN 추가 — 결과는 늘기만 함, 오류만(only_errors)은 쓰지 않음', () => {
  const off = errorFilters(false)
  const on = errorFilters(true)
  assert.deepEqual(filterRequest(off), { levels: ['ERROR', 'FATAL'] })
  assert.deepEqual(filterRequest(on), { levels: ['WARN', 'ERROR', 'FATAL'] })
  assert.ok(off.levels.every((l) => on.levels.includes(l)), '경고 포함은 상위 집합')
  assert.deepEqual([warnIncluded(off), warnIncluded(on)], [false, true])
  assert.equal(describeFilters(on), '레벨 WARN·ERROR·FATAL')
})

check('로그 레벨 색(DSH-524): 대소문자 무시, WARNING · TRACE 도 묶고 모르는 값은 none', () => {
  assert.deepEqual(['FATAL', 'error', 'Warn', 'WARNING', 'INFO', 'DEBUG', 'TRACE', '', 'X'].map(levelTone), ['fatal', 'error', 'warn', 'warn', 'info', 'debug', 'debug', 'none', 'none'])
  assert.equal(levelTone(null), 'none')
})

console.log(`\n${passed} passed`)
