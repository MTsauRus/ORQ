// DSH-507 로그 한 줄의 네 시각(발생 · 수집 · 수신 · 저장) 사이 구간 지연과 점검 판정.
// 발생 · 수집은 장비 시계, 수신 · 저장은 서버 시계다. 장비 ↔ 서버를 잇는 구간은 전송 대기와 시계 차이가 섞인 값이라
// 시계 편차로 단정하지 않는다(원장 DSH-507). 판정은 "점검 신호"까지만 한다.

export interface TimedRow {
  /** UTC ISO 8601 */
  eventTime: string
  /** collected_at 이면 발생 시각이 없거나 틀려 수집 시각으로 대체된 값 */
  eventTimeSource: 'raw' | 'collected_at'
  collectedAt: string
  /** 응답에 없을 수 있다(필드 선택 사항) */
  receivedAt: string | null
  storedAt: string
}

export type GapKey = 'collect' | 'transfer' | 'store'
/** ok: 기준 안 · negative: 음수(기준 넘음) · large: 큰 지연 · replaced: 발생 시각 대체 · unknown: 시각 없음/읽을 수 없음 */
export type GapState = 'ok' | 'negative' | 'large' | 'replaced' | 'unknown'
export type ClockKind = 'device' | 'device-server' | 'server'

export interface GapRule {
  key: GapKey
  label: string
  from: TimeKey
  to: TimeKey
  clocks: ClockKind
  /** 이보다 더 음수면 negative. 시계가 다른 구간은 묶음 전송 · 초 단위 시계를 감안해 1초 */
  negativeToleranceMs: number
  /** 이보다 크면 large */
  largeMs: number
  meaning: string
  negativeMeaning: string
  largeMeaning: string
}

export type TimeKey = 'event' | 'collected' | 'received' | 'stored'

export const TIME_LABELS: Record<TimeKey, { label: string; who: string; clock: 'device' | 'server' }> = {
  event: { label: '발생', who: '장비 프로그램이 로그에 쓴 시각', clock: 'device' },
  collected: { label: '수집', who: '장비의 수집기(Fluent Bit)가 파일에서 읽은 시각', clock: 'device' },
  received: { label: '수신', who: '수집 서버가 요청을 받은 시각', clock: 'server' },
  stored: { label: '저장', who: 'DB(ClickHouse)에 들어간 시각', clock: 'server' },
}

export const GAP_RULES: readonly GapRule[] = [
  {
    key: 'collect', label: '발생 → 수집', from: 'event', to: 'collected', clocks: 'device',
    negativeToleranceMs: 1000, largeMs: 10_000,
    meaning: '파일에 기록되고 수집기가 읽기까지 걸린 시간. 로그 시각을 찍는 방식 차이도 섞인다.',
    negativeMeaning: '발생 시각이 수집보다 늦다 — 로그를 미리 쓰거나 로그 시각을 잘못 찍었을 수 있다.',
    largeMeaning: '수집기가 늦게 읽었다 — 수집기 멈춤 · 재시작 · 밀린 파일을 확인한다.',
  },
  {
    key: 'transfer', label: '수집 → 수신', from: 'collected', to: 'received', clocks: 'device-server',
    negativeToleranceMs: 1000, largeMs: 10_000,
    meaning: '장비에서 서버까지 전송 · 재전송 대기. 장비와 서버 시계 차이가 그대로 더해진다.',
    negativeMeaning: '서버가 수집보다 먼저 받은 것으로 나온다 — 장비 시계가 서버보다 빠를 가능성이 크다(시계 편차 추정).',
    largeMeaning: '전송이 늦었다 — 네트워크 · 재전송 · 수집 서버 거절(503)을 확인한다. 장비 시계가 느려도 커진다.',
  },
  {
    key: 'store', label: '수신 → 저장', from: 'received', to: 'stored', clocks: 'server',
    negativeToleranceMs: 0, largeMs: 30_000,
    meaning: '수집 서버가 받은 뒤 DB에 쓰기까지(Kafka · 저장 워커 대기). 같은 서버 시계라 시계 차이가 없다.',
    negativeMeaning: '같은 서버 시계인데 음수다 — 서버 시각 설정 또는 기록 값을 점검한다.',
    largeMeaning: '저장이 밀렸다 — Kafka 적체 · 저장 워커 · DB 상태를 확인한다(장비 상태의 저장 지연 띠와 같은 30초 기준).',
  },
]

export interface Gap {
  rule: GapRule
  /** 끝 - 시작(ms). replaced · unknown 이면 null */
  ms: number | null
  state: GapState
}

const FRACTION = /(\.\d{3})\d+/

/** ISO 시각 → epoch ms. 마이크로초(collected_at)는 밀리초로 자른다. 못 읽으면 null */
export function parseTime(value: string | null | undefined): number | null {
  if (!value) return null
  const ms = Date.parse(value.replace(FRACTION, '$1'))
  return Number.isFinite(ms) ? ms : null
}

function timeOf(row: TimedRow, key: TimeKey): string | null {
  switch (key) {
    case 'event': return row.eventTime
    case 'collected': return row.collectedAt
    case 'received': return row.receivedAt
    case 'stored': return row.storedAt
  }
}

export function judge(rule: GapRule, ms: number): GapState {
  if (ms < -rule.negativeToleranceMs) return 'negative'
  if (ms > rule.largeMs) return 'large'
  return 'ok'
}

export function timeGaps(row: TimedRow): Gap[] {
  return GAP_RULES.map((rule) => {
    if (rule.from === 'event' && row.eventTimeSource !== 'raw') return { rule, ms: null, state: 'replaced' }
    const from = parseTime(timeOf(row, rule.from))
    const to = parseTime(timeOf(row, rule.to))
    if (from === null || to === null) return { rule, ms: null, state: 'unknown' }
    const ms = to - from
    return { rule, ms, state: judge(rule, ms) }
  })
}

export interface GapStats {
  rule: GapRule
  /** 값이 있는 행 수 */
  count: number
  median: number | null
  max: number | null
  min: number | null
  negative: number
  large: number
  /** replaced + unknown */
  skipped: number
}

export interface GapSummary {
  rows: number
  /** 세 구간 중 하나라도 negative · large 인 행 수 */
  flaggedRows: number
  stats: GapStats[]
}

function median(sorted: number[]): number | null {
  if (sorted.length === 0) return null
  const mid = sorted.length >> 1
  return sorted.length % 2 ? sorted[mid] : Math.round((sorted[mid - 1] + sorted[mid]) / 2)
}

export function summarizeGaps(rows: readonly TimedRow[]): GapSummary {
  const values: number[][] = GAP_RULES.map(() => [])
  const negative = GAP_RULES.map(() => 0)
  const large = GAP_RULES.map(() => 0)
  const skipped = GAP_RULES.map(() => 0)
  let flaggedRows = 0
  for (const row of rows) {
    let flagged = false
    timeGaps(row).forEach((gap, i) => {
      if (gap.ms === null) {
        skipped[i]++
        return
      }
      values[i].push(gap.ms)
      if (gap.state === 'negative') negative[i]++
      if (gap.state === 'large') large[i]++
      if (gap.state === 'negative' || gap.state === 'large') flagged = true
    })
    if (flagged) flaggedRows++
  }
  return {
    rows: rows.length,
    flaggedRows,
    stats: GAP_RULES.map((rule, i) => {
      const sorted = values[i].sort((a, b) => a - b)
      return {
        rule, count: sorted.length, median: median(sorted),
        max: sorted.length ? sorted[sorted.length - 1] : null,
        min: sorted.length ? sorted[0] : null,
        negative: negative[i], large: large[i], skipped: skipped[i],
      }
    }),
  }
}

/** 지연 표시: 1초 미만은 ms, 1분 미만은 소수 한 자리 초, 그 이상은 분 · 초. 음수는 앞에 '−' */
export function formatGap(ms: number | null): string {
  if (ms === null) return '—'
  const sign = ms < 0 ? '−' : ''
  const abs = Math.abs(ms)
  if (abs < 1000) return `${sign}${abs}ms`
  if (abs < 60_000) return `${sign}${(abs / 1000).toFixed(1)}초`
  const totalSec = Math.round(abs / 1000)
  const h = Math.floor(totalSec / 3600)
  const m = Math.floor((totalSec % 3600) / 60)
  const s = totalSec % 60
  return h ? `${sign}${h}시간 ${m}분` : `${sign}${m}분 ${s}초`
}

export const STATE_LABEL: Record<GapState, string> = {
  ok: '정상 범위',
  negative: '음수 · 점검',
  large: '큰 지연 · 점검',
  replaced: '발생 시각 대체',
  unknown: '시각 없음',
}
