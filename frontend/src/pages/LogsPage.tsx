import { useMemo, useState } from 'react'
import type { NoiseClass, NoiseFilter, StoredLog } from '../api'
import DeviceCombo from '../components/DeviceCombo'
import { eventLabel } from '../eventLabels'
import { Badge, Icon } from '../ui'
import LevelBadge from '../components/LevelBadge'
import LogDetailModal from './LogDetailModal'
import LogFilterFields from './LogFilterFields'
import { activeCount, describeFilters, errorFilters, warnIncluded } from './logFilters'
import { DISPLAY_TZ, displayFormat, type LogSearch } from './useLogSearch'

// 서버에서 내용 검색 · 분류 조건(DSH-503: 로그 종류 · 레벨 · 그룹 · 오류만)으로 거른 요약 행을 받는다.
// 결과 위 레벨·그룹 선택은 받은 행 안에서만 거르는 보조 필터다.
// BUF-304: 기본 보기는 반복 · 주기 로그를 서버에서 뺀다(noise=exclude). 저장은 그대로다.

const PAGE_SIZE = 20
const ALL = '전체'

const NOISE_VIEWS: { value: NoiseFilter; label: string }[] = [
  { value: 'exclude', label: '반복·주기 숨김(기본)' },
  { value: 'include', label: '모두' },
  { value: 'only', label: '숨긴 것만' },
]
type HiddenClass = Exclude<NoiseClass, 'none'>
/** 배지 글자. 색은 App.css의 .b-주기 · .b-반복 */
const NOISE_BADGE: Record<HiddenClass, string> = { periodic: '주기', repeat: '반복' }
const NOISE_LABEL: Record<HiddenClass, string> = { periodic: '주기 스냅샷', repeat: '반복 대기' }

const levelClass = (level: string) => {
  const l = level.toUpperCase()
  return l === 'ERROR' || l === 'FATAL' ? 'error-row' : l === 'WARN' ? 'warn-row' : undefined
}

/** logs: 로그 조회. errors: 오류 모아보기(DSH-522) — 같은 검색 · 결과표 · 상세 창에 레벨 조건(ERROR · FATAL, 경고 포함이면 WARN)만 고정 */
export type LogsPageMode = 'logs' | 'errors'

export default function LogsPage({ q, mode = 'logs' }: { q: LogSearch; mode?: LogsPageMode }) {
  const { state } = q
  const errors = mode === 'errors'
  return (
    <>
      <section className="panel query-panel">
        <div className="panel-header">
          <h2>
            <Icon name="search" /> 조회 조건
          </h2>
        </div>
        <form className="panel-body query-form" onSubmit={q.search}>
          {!errors && (
            <label>
              저장 상태
              <select value={q.storage} onChange={(e) => q.setStorage(e.target.value as 'stored' | 'failed')}>
                <option value="stored">정상 저장</option><option value="failed">적재 실패</option>
              </select>
            </label>
          )}
          <label>
            장비(선택)
            <DeviceCombo value={q.deviceId} onChange={q.setDeviceId} devices={q.devices} onLoad={q.loadDevices} />
          </label>
          <label>
            <span>
              시작 <span className="tz">{DISPLAY_TZ}</span>
            </span>
            <input type="datetime-local" step={1} value={q.from} onChange={(e) => q.setFrom(e.target.value)} required />
          </label>
          <label>
            <span>
              끝(미포함) <span className="tz">{DISPLAY_TZ}</span>
            </span>
            <input type="datetime-local" step={1} value={q.to} onChange={(e) => q.setTo(e.target.value)} required />
          </label>
          <label>
            최대 행
            <input
              type="number"
              min={1}
              max={500}
              value={q.limit}
              onChange={(e) => q.setLimit(Number(e.target.value))}
              required
            />
          </label>
          {!errors && (
            <label title="반복·주기 로그도 저장돼 있습니다. 목록에서만 숨깁니다">
              보기
              <select value={q.noise} onChange={(e) => q.changeNoise(e.target.value as NoiseFilter)}>
                {NOISE_VIEWS.map((v) => (
                  <option key={v.value} value={v.value}>
                    {v.label}
                  </option>
                ))}
              </select>
            </label>
          )}
          <label>
            내용 포함 검색
            <input value={q.text} onChange={(e) => q.setText(e.target.value)} placeholder="JSON 문자열 값 검색" />
          </label>
          {errors ? (
            <label className="lf-check" title="레벨 WARN도 함께 봅니다. 레벨이 INFO인 실패 결과 줄은 로그 조회의 '오류만'으로 확인하세요">
              <input type="checkbox" checked={warnIncluded(q.filters)} onChange={(e) => q.changeFilters(errorFilters(e.target.checked))} />
              경고 포함(WARN)
            </label>
          ) : (
            <LogFilterFields value={q.filters} onChange={q.setFilters} />
          )}
          <div className="actions">
            <button type="button" className="button" onClick={q.setLastHour}>
              최근 1시간
            </button>
            <button type="submit" className="button primary" disabled={state.kind === 'loading'}>
              {state.kind === 'loading' ? '조회 중…' : '조회'}
            </button>
          </div>
        </form>
      </section>

      {state.kind === 'idle' && <p className="status">기간을 정하고 조회를 누르세요.</p>}
      {state.kind === 'loading' && (
        <p className="status" role="status">
          불러오는 중…
        </p>
      )}
      {state.kind === 'error' && (
        <p className="status error" role="alert">
          조회 실패 — {state.message}
        </p>
      )}
      {state.kind === 'done' && (
        <>
          {state.statsMessage && <p className="status" role="status">{state.statsMessage}</p>}
          <ResultPanel key={`${state.page.from}|${state.page.to}|${state.page.deviceId}|${state.page.noise}|${state.page.text}|${describeFilters(state.page.filters)}|${state.page.items[0]?.offset}`} state={state} onNext={q.nextPage} mode={mode} />
        </>
      )}
    </>
  )
}

function ResultPanel({ state, onNext, mode }: { state: Extract<LogSearch['state'], { kind: 'done' }>; onNext: () => void; mode: LogsPageMode }) {
  const { page, summary } = state
  const items = page.items
  const [level, setLevel] = useState(ALL)
  const [group, setGroup] = useState(ALL)
  const [pageIdx, setPageIdx] = useState(0)
  const [detail, setDetail] = useState<StoredLog | null>(null)

  const levels = useMemo(() => [...new Set(items.map((r) => r.level || '—'))].sort(), [items])
  const groups = useMemo(() => [...new Set(items.map((r) => r.eventGroup || '—'))].sort(), [items])
  const filtered = useMemo(() => {
    return items.filter(
      (r) =>
        (level === ALL || (r.level || '—') === level) &&
        (group === ALL || (r.eventGroup || '—') === group),
    )
  }, [items, level, group])

  const pages = Math.max(1, Math.ceil(filtered.length / PAGE_SIZE))
  const current = Math.min(pageIdx, pages - 1)
  const rows = filtered.slice(current * PAGE_SIZE, current * PAGE_SIZE + PAGE_SIZE)
  const invalid = summary?.byParseStatus.INVALID ?? 0
  const noiseRows = summary ? summary.byNoiseClass.periodic + summary.byNoiseClass.repeat : 0
  const noiseState = { exclude: '숨김', include: '포함', only: '만 표시' }[page.noise]
  // 이 보기 조건에 맞는 기간 전체 건수. 목록은 그 앞에서 limit개다.
  const reset = () => {
    setLevel(ALL)
    setGroup(ALL)
    setPageIdx(0)
  }
  const pick = (setter: (v: string) => void) => (v: string) => {
    setter(v)
    setPageIdx(0)
  }

  return (
    <section className="panel logs-panel">
      <div className="panel-header">
        <div className="log-tabs">
          <span>
            {mode === 'errors' ? '오류 모아보기' : page.storage === 'failed' ? '적재 실패' : '정상 저장'} 조회 결과 <span>{page.count.toLocaleString()}</span>
          </span>
        </div>
        <div className="log-header-right">
          <span className="dot green" />
          {mode === 'errors' ? <>레벨 {page.filters.levels.join(', ')}</> : summary ? <>정상 저장 기간 전체 {summary.total.toLocaleString()}건(내용 · 분류 조건 적용 전) · 반복·주기 {noiseRows.toLocaleString()}건 {noiseState} · 정상{' '}
            {(summary.byParseStatus.VALID ?? 0).toLocaleString()} · 형식 오류 {invalid.toLocaleString()}</> : '기간 전체 통계 없음'}
          {page.text && ` · 내용 포함: ${page.text}`}
          {mode !== 'errors' && activeCount(page.filters) > 0 && ` · 분류: ${describeFilters(page.filters)}`}
          {page.nextCursor && ' · 다음 결과 있음'}
        </div>
      </div>
      <div className="filter-bar">
        <select aria-label="레벨 필터" value={level} onChange={(e) => pick(setLevel)(e.target.value)}>
          <option value={ALL}>전체 레벨</option>
          {levels.map((l) => (
            <option key={l}>{l}</option>
          ))}
        </select>
        <select aria-label="그룹 필터" value={group} onChange={(e) => pick(setGroup)(e.target.value)}>
          <option value={ALL}>전체 그룹</option>
          {groups.map((g) => (
            <option key={g}>{g}</option>
          ))}
        </select>
        <button type="button" className="icon-button" aria-label="필터 초기화" title="필터 초기화" onClick={reset}>
          <Icon name="refresh" size={15} />
        </button>
      </div>
      <div className="table-scroll">
        <table className="logs-table">
          <thead>
            <tr>
              <th>레벨</th>
              <th>이벤트 시각 ({DISPLAY_TZ})</th>
              <th>장비</th>
              <th>그룹 / 이벤트</th>
              <th>내용</th>
              <th />
            </tr>
          </thead>
          <tbody>
            {rows.map((r) => (
              <tr
                key={`${r.deviceId}:${r.source}:${r.offset}`}
                className={r.parseStatus === 'INVALID' ? 'error-row' : levelClass(r.level)}
                tabIndex={0}
                onClick={() => setDetail(r)}
                onKeyDown={(e) => e.key === 'Enter' && setDetail(r)}
              >
                {/* DSH-524: 레벨을 맨 앞에 색 배지로 */}
                <td className="level-cell">
                  <LevelBadge level={r.level} />
                </td>
                <td className="mono" title={`${r.eventTime} UTC`}>
                  {displayFormat.format(new Date(r.eventTime))}
                  {r.eventTimeSource !== 'raw' && (
                    <>
                      {' '}
                      <Badge text="수집 시각" title="원문 시각이 없거나 틀려 수집 시각으로 대체" />
                    </>
                  )}
                </td>
                <td className="vehicle-cell">{r.deviceId}</td>
                <td>
                  <EventCell group={r.eventGroup} name={r.eventName} />
                  {r.noiseClass !== 'none' && (
                    <Badge text={NOISE_BADGE[r.noiseClass]} title={`${NOISE_LABEL[r.noiseClass]} · 기본 보기에서 숨김`} />
                  )}
                </td>
                <td className="message-cell" title={r.canonical.failure_reason || (r.parseStatus === 'VALID' ? r.searchText : r.parseError)}>
                  {r.canonical.failure_reason || (r.parseStatus === 'VALID' ? r.searchText || '—' : r.parseError)}
                </td>
                <td>
                  <Icon name="chevron" size={14} />
                </td>
              </tr>
            ))}
          </tbody>
        </table>
        {filtered.length === 0 && (
          <div className="empty">
            {items.length ? '필터에 맞는 로그가 없습니다.'
              : mode === 'errors' ? `조회 조건에 맞는 ${page.filters.levels.join(' · ')} 로그가 없습니다${page.deviceId || page.text ? '' : '(이 기간 전체 장비)'}.`
              : activeCount(page.filters) > 0 ? `조회 조건에 맞는 로그가 없습니다(분류: ${describeFilters(page.filters)}).` : '조회 조건에 맞는 로그가 없습니다.'}
            {items.length > 0 && (
              <button type="button" className="text-button" onClick={reset}>
                필터 초기화
              </button>
            )}
          </div>
        )}
      </div>
      <div className="table-footer">
        <span>
          {filtered.length.toLocaleString()}건
        </span>
        <div>
          <span>페이지당 {PAGE_SIZE}건</span>
          <div className="pager">
            <button
              type="button"
              className="pagination"
              aria-label="이전 페이지"
              disabled={current === 0}
              onClick={() => setPageIdx(current - 1)}
            >
              <Icon name="collapse" size={13} />
            </button>
            <span>
              {current + 1} / {pages}
            </span>
            <button
              type="button"
              className="pagination"
              aria-label="다음 페이지"
              disabled={current >= pages - 1}
              onClick={() => setPageIdx(current + 1)}
            >
              <Icon name="chevron" size={13} />
            </button>
          </div>
          {page.nextCursor && <button type="button" className="button" onClick={onNext}>다음 {page.limit}행 조회</button>}
        </div>
      </div>
      {detail && (
        <LogDetailModal key={`${detail.deviceId}|${detail.source}|${detail.offset}`} row={detail} rows={items} noiseHidden={page.noise === 'exclude'} onClose={() => setDetail(null)} />
      )}
    </section>
  )
}

/** 한글 이름(표에 있을 때)과 원본 grp / ev 코드를 함께 보여 준다. 코드는 바꾸지 않는다. */
function EventCell({ group, name }: { group: string; name: string }) {
  const code = `${group || '—'} / ${name || '—'}`
  const label = eventLabel(group, name)
  if (!label) return <span className="mono">{code}</span>
  return (
    <>
      <span>{label}</span>
      <span className="mono event-code">{code}</span>
    </>
  )
}
