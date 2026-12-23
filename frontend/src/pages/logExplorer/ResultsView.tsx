import { useMemo, useState } from 'react'
import type { StoredLog } from '../../api.ts'
import { eventLabel } from '../../eventLabels.ts'
import { Badge } from '../../ui.tsx'
import LevelBadge from '../../components/LevelBadge.tsx'
import LogDetailModal from '../LogDetailModal.tsx'
import { displayFormat } from '../useLogSearch.ts'
import { PAGE_SIZE, ROW_SORT_OPTIONS, isErrorRow, rowKey, sortRows, type RowSort } from './logQuery.ts'
import type { LogExplorer } from './useLogExplorer.ts'
import { MOBILE_QUERY, useMediaQuery } from './useMediaQuery.ts'

// DSH-526 FE-2 목록 · FE-7 적재 실패 목록. 위 검색 조건으로 거른 결과를 한 목록으로 보이고, 불러온 줄을 정렬만 한다(다시 조회하지 않음).

const nf = new Intl.NumberFormat()
const HIDDEN_BADGE = { periodic: '주기', repeat: '반복' } as const
/** 결과가 없을 때의 빈 목록(렌더마다 새 배열이 생기지 않게) */
const NO_ROWS: StoredLog[] = []

const levelClass = (r: StoredLog) => {
  if (r.parseStatus === 'INVALID') return 'error-row'
  const l = r.level.toUpperCase()
  return l === 'ERROR' || l === 'FATAL' ? 'error-row' : l === 'WARN' ? 'warn-row' : undefined
}

/** onOpenDevice: 장비 ID 를 누르면 그 기기 상세(전체 관제)로 */
export default function ResultsView({ x, onOpenDevice }: { x: LogExplorer; onOpenDevice?: (deviceId: string) => void }) {
  const { list, applied } = x
  const mobile = useMediaQuery(MOBILE_QUERY)
  const [detail, setDetail] = useState<StoredLog | null>(null)
  const [sort, setSort] = useState<RowSort>('newest')
  const failed = applied?.draft.track === 'failed'
  const rows = list.kind === 'ready' ? list.rows : NO_ROWS
  const sorted = useMemo(() => sortRows(rows, sort), [rows, sort])

  if (list.kind === 'idle') return <p className="status">조건을 정하고 검색을 누르세요.</p>
  if (list.kind === 'loading') return <p className="status" role="status">로그를 불러오는 중…</p>
  if (list.kind === 'error') {
    return (
      <p className="status error" role="alert">
        조회 실패 — {list.message} <button type="button" className="text-button" onClick={x.retry}>다시 시도</button>
      </p>
    )
  }

  return (
    <section className="panel logs-panel lx-results" aria-label="로그 목록">
      {(failed || rows.length > 0) && (
      <div className="panel-header lx-results-head">
        {failed && <Badge text="적재 실패" />}
        {rows.length > 0 && (
          <div className="lx-group-tools">
            <label>정렬
              <select value={sort} onChange={(e) => setSort(e.target.value as RowSort)}>
                {ROW_SORT_OPTIONS.map((o) => <option key={o.value} value={o.value}>{o.label}</option>)}
              </select>
            </label>
          </div>
        )}
      </div>
      )}

      {rows.length === 0 ? (
        <div className="empty">조건에 맞는 로그가 없어요. 기간을 넓히거나 조건을 줄여 보세요.</div>
      ) : (
        <LogRows rows={sorted} failed={failed} mobile={mobile} showDevice onOpen={setDetail} onOpenDevice={onOpenDevice} />
      )}

      <div className="table-footer lx-more">
        {list.more.kind === 'error' && (
          <span className="lx-more-err" role="alert">더 불러오지 못했어요 — {list.more.message} · 이미 받은 {nf.format(rows.length)}건은 그대로예요</span>
        )}
        {list.nextCursor ? (
          <button type="button" className="button lx-more-btn" disabled={list.more.kind === 'loading'} onClick={() => void x.loadMore()}>
            {list.more.kind === 'loading' ? '불러오는 중…' : list.more.kind === 'error' ? '다시 시도' : `${PAGE_SIZE}건 더 보기`}
          </button>
        ) : rows.length > 0 && <span>마지막 줄</span>}
      </div>

      {detail && (
        <LogDetailModal key={rowKey(detail)} row={detail} rows={sorted} noiseHidden={applied?.draft.noise === 'exclude'} onClose={() => setDetail(null)} />
      )}
    </section>
  )
}

function EventText({ r }: { r: StoredLog }) {
  const label = eventLabel(r.eventGroup, r.eventName)
  const code = `${r.eventGroup}/${r.eventName}`
  return label ? <>{label} <span className="mono event-code">{code}</span></> : <span className="mono">{code}</span>
}

const content = (r: StoredLog) => r.canonical.failure_reason ? (r.parseError || r.searchText) : r.parseStatus === 'VALID' ? r.searchText : r.parseError

export function LogRows({ rows, failed, mobile, showDevice, onOpen, onOpenDevice }: {
  rows: StoredLog[]; failed: boolean; mobile: boolean; showDevice: boolean; onOpen: (r: StoredLog) => void
  /** 장비 ID 를 누름(없으면 글자만) — 줄 누르기(상세 창)와 따로 */
  onOpenDevice?: (deviceId: string) => void
}) {
  const deviceCell = (id: string) => onOpenDevice
    ? (
        <span className="vehicle-cell lx-device-link" role="link" tabIndex={0} title={`${id} 기기 상세 보기`}
          onClick={(e) => { e.stopPropagation(); onOpenDevice(id) }}
          onKeyDown={(e) => { if (e.key === 'Enter') { e.stopPropagation(); e.preventDefault(); onOpenDevice(id) } }}>{id}</span>
      )
    : <span className="vehicle-cell">{id}</span>
  if (mobile) {
    return (
      <ul className="lx-cards-list">
        {rows.map((r) => (
          <li key={rowKey(r)}>
            <button type="button" className={`lx-log-card ${levelClass(r) ?? ''}`} onClick={() => onOpen(r)}>
              <span className="lx-log-top">
                {failed ? <Badge text="실패" /> : <LevelBadge level={r.level} />}
                <span className="mono" title={`${r.eventTime} UTC`}>{displayFormat.format(new Date(r.eventTime))}</span>
                {r.eventTimeSource !== 'raw' && <Badge text="수집 시각" title="원문 시각을 읽지 못해 수집 시각으로 정렬했습니다" />}
                {showDevice && deviceCell(r.deviceId)}
              </span>
              <span className="lx-log-event">{failed ? <span className="mono">{r.canonical.failure_reason}</span> : <EventText r={r} />}
                {r.noiseClass !== 'none' && <Badge text={HIDDEN_BADGE[r.noiseClass]} />}</span>
              <span className="lx-log-msg">{content(r) || '—'}</span>
            </button>
          </li>
        ))}
      </ul>
    )
  }
  return (
    <div className="table-scroll">
      <table className="logs-table lx-table">
        <thead>
          <tr>
            <th>발생 시각</th>
            {showDevice && <th>장비</th>}
            {failed ? <th>실패 사유</th> : <th>레벨</th>}
            <th>이벤트</th>
            <th>내용</th>
          </tr>
        </thead>
        <tbody>
          {rows.map((r) => (
            <tr key={rowKey(r)} tabIndex={0} className={levelClass(r)} onClick={() => onOpen(r)} onKeyDown={(e) => e.key === 'Enter' && onOpen(r)}>
              <td className="mono" title={`${r.eventTime} UTC`}>
                {displayFormat.format(new Date(r.eventTime))}
                {r.eventTimeSource !== 'raw' && <> <Badge text="수집 시각" title="원문 시각을 읽지 못해 수집 시각으로 정렬했습니다" /></>}
              </td>
              {showDevice && <td>{deviceCell(r.deviceId)}</td>}
              {failed
                ? <td className="mono">{r.canonical.failure_reason || '—'}</td>
                : <td className="level-cell"><LevelBadge level={r.level} />{isErrorRow(r) && r.level !== 'ERROR' && r.level !== 'FATAL' && <> <Badge text="실패" title="result=fail" /></>}</td>}
              <td><EventText r={r} />{r.noiseClass !== 'none' && <> <Badge text={HIDDEN_BADGE[r.noiseClass]} /></>}</td>
              <td className="message-cell" title={content(r)}>{content(r) || '—'}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}
