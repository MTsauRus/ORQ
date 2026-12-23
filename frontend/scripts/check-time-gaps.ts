// DSH-507 시각 구간 지연 · 판정(src/pages/timeGaps.ts) 검사 — 지어낸 시각만 쓴다(실제 로그 없음). 실행: npm run test:logs
// 구간 계산 · 경계(±1초 · 0 · 10초 · 30초) · 발생 시각 대체 · 수신 시각 없음 · 마이크로초 · 요약(중앙값 · 최대 · 건수) · 표시 형식.
import assert from 'node:assert/strict'

import { formatGap, parseTime, summarizeGaps, timeGaps, type TimedRow } from '../src/pages/timeGaps.ts'

let passed = 0
function check(name: string, fn: () => void) {
  fn()
  passed++
  console.log(`ok - ${name}`)
}

const BASE = Date.parse('2030-01-01T00:00:00.000Z')
const iso = (ms: number) => new Date(BASE + ms).toISOString()

/** 발생 0 기준 상대 ms로 네 시각을 만든다 */
function row(collect: number, transfer: number | null, store: number, source: TimedRow['eventTimeSource'] = 'raw'): TimedRow {
  const collected = collect
  const received = transfer === null ? null : collected + transfer
  return {
    eventTime: iso(0), eventTimeSource: source, collectedAt: iso(collected),
    receivedAt: received === null ? null : iso(received), storedAt: iso((received ?? collected) + store),
  }
}

const states = (r: TimedRow) => timeGaps(r).map((g) => g.state)
const values = (r: TimedRow) => timeGaps(r).map((g) => g.ms)

check('세 구간 값: 발생→수집 · 수집→수신 · 수신→저장', () => {
  assert.deepEqual(values(row(800, 1200, 30)), [800, 1200, 30])
  assert.deepEqual(states(row(800, 1200, 30)), ['ok', 'ok', 'ok'])
})

check('시계가 다른 구간은 −1초까지 정상, 그보다 더 음수면 음수', () => {
  assert.deepEqual(states(row(-1000, -1000, 0)).slice(0, 2), ['ok', 'ok'])
  assert.deepEqual(states(row(-1001, -1001, 0)).slice(0, 2), ['negative', 'negative'])
})

check('같은 서버 시계(수신→저장)는 0 미만이면 바로 음수', () => {
  assert.equal(states(row(0, 0, 0))[2], 'ok')
  assert.equal(states(row(0, 0, -1))[2], 'negative')
})

check('큰 지연 경계: 발생→수집 · 수집→수신 10초, 수신→저장 30초(초과만)', () => {
  assert.deepEqual(states(row(10_000, 10_000, 30_000)), ['ok', 'ok', 'ok'])
  assert.deepEqual(states(row(10_001, 10_001, 30_001)), ['large', 'large', 'large'])
})

check('발생 시각이 수집 시각으로 대체된 행은 발생→수집을 계산하지 않음', () => {
  const g = timeGaps(row(0, 500, 20, 'collected_at'))
  assert.equal(g[0].state, 'replaced')
  assert.equal(g[0].ms, null)
  assert.deepEqual(g.slice(1).map((x) => x.ms), [500, 20])
})

check('수신 시각이 없으면 수집→수신 · 수신→저장은 모름', () => {
  assert.deepEqual(states(row(100, null, 50)), ['ok', 'unknown', 'unknown'])
})

check('읽을 수 없는 시각은 모름', () => {
  const r = { ...row(100, 100, 100), storedAt: 'not-a-time' }
  assert.equal(timeGaps(r)[2].state, 'unknown')
})

check('수집 시각 마이크로초는 밀리초로 자름', () => {
  assert.equal(parseTime('2030-01-01T00:00:01.123999Z'), BASE + 1123)
  assert.equal(parseTime('2030-01-01T00:00:01Z'), BASE + 1000)
  assert.equal(parseTime(null), null)
  const r: TimedRow = {
    eventTime: '2030-01-01T00:00:00.000Z', eventTimeSource: 'raw', collectedAt: '2030-01-01T00:00:00.500750Z',
    receivedAt: '2030-01-01T00:00:01.000Z', storedAt: '2030-01-01T00:00:01.020Z',
  }
  assert.deepEqual(values(r), [500, 500, 20])
})

check('요약: 구간별 건수 · 중앙값 · 최대 · 최소 · 음수 · 큰 지연 · 제외, 점검 행 수', () => {
  const rows = [
    row(100, 200, 10),
    row(300, -5000, 20), // 수집→수신 음수
    row(500, 400, 40_000), // 수신→저장 큰 지연
    row(0, 600, 30, 'collected_at'), // 발생→수집 제외
  ]
  const s = summarizeGaps(rows)
  assert.equal(s.rows, 4)
  assert.equal(s.flaggedRows, 2)
  const [collect, transfer, store] = s.stats
  assert.deepEqual([collect.count, collect.median, collect.max, collect.min, collect.skipped], [3, 300, 500, 100, 1])
  assert.deepEqual([transfer.count, transfer.median, transfer.max, transfer.min, transfer.negative], [4, 300, 600, -5000, 1])
  assert.deepEqual([store.count, store.median, store.max, store.large], [4, 25, 40_000, 1])
})

check('요약: 빈 결과', () => {
  const s = summarizeGaps([])
  assert.equal(s.rows, 0)
  assert.equal(s.flaggedRows, 0)
  assert.ok(s.stats.every((x) => x.count === 0 && x.median === null && x.max === null))
})

check('표시 형식', () => {
  assert.equal(formatGap(null), '—')
  assert.equal(formatGap(0), '0ms')
  assert.equal(formatGap(999), '999ms')
  assert.equal(formatGap(-8393), '−8.4초')
  assert.equal(formatGap(59_949), '59.9초')
  assert.equal(formatGap(61_000), '1분 1초')
  assert.equal(formatGap(3_725_000), '1시간 2분')
})

check('5,000행 요약은 50ms 안', () => {
  const rows = Array.from({ length: 5000 }, (_, i) => row(i % 2000, (i * 7) % 3000 - 1500, i % 100))
  const t = performance.now()
  summarizeGaps(rows)
  const ms = performance.now() - t
  assert.ok(ms < 50, `${ms.toFixed(1)}ms`)
})

console.log(`\n${passed} passed`)
