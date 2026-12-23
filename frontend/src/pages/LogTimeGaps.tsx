import {
  GAP_RULES, STATE_LABEL, TIME_LABELS, formatGap, parseTime, timeGaps,
  type Gap, type GapRule, type TimeKey, type TimedRow,
} from './timeGaps'
import { DISPLAY_TZ, displayFormat } from './useLogSearch'
import '../styles/time-gaps.css'

// DSH-507 수집 지연 · 시계 편차 표시: 상세 창의 단계별 시각 표(네 단계 — 줄마다 시각 · 시계 · 앞 단계에서 걸린 시간 · 판정).
// 장비 시계와 서버 시계를 잇는 구간은 전송 대기와 시계 차이가 섞인다 — 화면은 "점검 신호 · 추정"까지만 말한다.
// 시각은 화면 시간대로 한 번만 쓰고 UTC 원문은 칸의 title 에 둔다. 설명 문장은 화면에 쓰지 않는다 — 단계 뜻 · 구간 뜻 · 판정 기준은 칸의 title,
// 기준을 넘은 줄에만 무엇을 확인할지 한 줄을 붙인다.

const ORDER: TimeKey[] = ['event', 'collected', 'received', 'stored']
const CLOCK_TEXT = { device: '장비', server: '서버' } as const

function timeValue(row: TimedRow, key: TimeKey): string | null {
  return key === 'event' ? row.eventTime : key === 'collected' ? row.collectedAt : key === 'received' ? row.receivedAt : row.storedAt
}

function localTime(value: string | null): string {
  const ms = parseTime(value)
  return ms === null ? '—' : displayFormat.format(new Date(ms))
}

function stateHint(gap: Gap): string {
  switch (gap.state) {
    case 'negative': return gap.rule.negativeMeaning
    case 'large': return gap.rule.largeMeaning
    case 'replaced': return '원문에 발생 시각이 없거나 틀려 수집 시각으로 대체했다 — 이 구간은 계산하지 않는다.'
    case 'unknown': return '시각이 응답에 없거나 읽을 수 없다.'
    case 'ok': return ''
  }
}

/** 구간 이름(예: 발생에서 수집까지) */
const spanName = (rule: GapRule) => `${TIME_LABELS[rule.from].label}에서 ${TIME_LABELS[rule.to].label}까지`

/** 판정 기준 한 줄(규칙 값 그대로) */
function threshold(rule: GapRule): string {
  const negative = rule.negativeToleranceMs === 0 ? '0 미만이면 음수' : `−${rule.negativeToleranceMs / 1000}초 미만이면 음수`
  return `${negative}, ${rule.largeMs / 1000}초 초과면 큰 지연`
}

/** 판정 칸 머리의 title: 구간마다 판정 기준 한 줄 */
const CRITERIA = GAP_RULES.map((rule) => `${spanName(rule)}: ${threshold(rule)}`).join('\n')

/** 로그 상세 창: 발생 · 수집 · 수신 · 저장 네 단계의 시각과 앞 단계에서 걸린 시간 · 판정을 표 하나로 보여 준다 */
export function TimeStageTable({ row }: { row: TimedRow }) {
  const gaps = timeGaps(row)
  return (
    <section className="time-gaps" aria-label="단계별 시각과 지연">
      <h3>단계별 시각</h3>
      <table className="tg-table">
        <thead>
          <tr>
            <th scope="col">단계</th>
            <th scope="col">시각 ({DISPLAY_TZ})</th>
            <th scope="col">시계</th>
            <th scope="col" className="tg-num">앞 단계에서</th>
            <th scope="col" title={CRITERIA}>판정</th>
          </tr>
        </thead>
        <tbody>
          {ORDER.map((key, i) => {
            const t = TIME_LABELS[key]
            const value = timeValue(row, key)
            const gap = i > 0 ? gaps[i - 1] : null
            const flagged = gap?.state === 'negative' || gap?.state === 'large'
            const hint = gap ? stateHint(gap) : ''
            return (
              <tr key={key}>
                <th scope="row" title={t.who}>{t.label}</th>
                <td className="mono" title={value ? `${value} UTC` : undefined}>{localTime(value)}</td>
                <td>{CLOCK_TEXT[t.clock]}</td>
                <td className="tg-num" title={gap?.rule.meaning}>{gap ? formatGap(gap.ms) : ''}</td>
                <td className={`tg-verdict${flagged ? ' tg-flag' : ''}`}>
                  {gap ? STATE_LABEL[gap.state] : row.eventTimeSource !== 'raw' ? '수집 시각으로 대체' : ''}
                  {hint && <small>{hint}</small>}
                </td>
              </tr>
            )
          })}
        </tbody>
      </table>

    </section>
  )
}
