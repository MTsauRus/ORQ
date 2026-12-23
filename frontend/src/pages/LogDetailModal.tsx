import { useEffect, useState } from 'react'
import { createPortal } from 'react-dom'
import { fetchLogDetail, type StoredLog } from '../api'
import type { DecodedLogDetail } from '../types/log-contract'
import LevelBadge from '../components/LevelBadge'
import { eventLabel } from '../eventLabels'
import { Badge } from '../ui'
import LogContextTimeline from './LogContextTimeline'
import { TimeStageTable } from './LogTimeGaps'
import { DISPLAY_TZ, displayFormat } from './useLogSearch'

// 로그 한 줄의 저장 정보 · 원문과 같은 장비 앞뒤 로그(DSH-503 /logs/context). 적재 실패 줄만 조회 결과 안 직전 이벤트(DSH-513).
// 모양(DSH-531, 2026-11-17): 기록 한 건을 위에서 아래로 읽는다 — 머리줄(레벨 · 장비 · 이벤트) → 항목 목록 → 단계별 시각 표 → JSON → 원문 → 앞뒤 로그.
// 시각은 화면 시간대로 한 번만 쓰고 UTC 원문은 title 에 둔다.

const TIMELINE = 8

interface Field {
  label: string
  value: string | number
  /** 칸의 title(예: UTC 원문 시각) */
  title?: string
  mono?: boolean
  /** 한 줄을 다 쓴다(긴 경로) */
  wide?: boolean
}

export default function LogDetailModal({
  row,
  rows,
  noiseHidden = false,
  onClose,
}: {
  row: StoredLog
  rows: StoredLog[]
  /** 목록이 반복 · 주기 로그를 숨긴 상태면 직전 이벤트에도 그 줄이 빠져 있다(BUF-304) */
  noiseHidden?: boolean
  onClose: () => void
}) {
  const [detail, setDetail] = useState<DecodedLogDetail | null>(null)
  const [error, setError] = useState('')
  useEffect(() => {
    const controller = new AbortController()
    void fetchLogDetail(row, controller.signal).then((result) => {
      if (!controller.signal.aborted) setDetail(result)
    }).catch((cause: unknown) => {
      if (!controller.signal.aborted) setError(cause instanceof Error ? cause.message : '상세를 불러오지 못했습니다.')
    })
    return () => controller.abort()
  }, [row])
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => e.key === 'Escape' && onClose()
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [onClose])

  // 서버 결과는 내림차순이다. 선택한 줄부터 더 오래된 같은 장비 이벤트를 보여 준다.
  const idx = rows.indexOf(row)
  const timeline = rows
    .slice(idx)
    .filter((r) => r.deviceId === row.deviceId)
    .slice(0, TIMELINE)
  const valid = row.parseStatus === 'VALID'
  // DSH-503: 정상 저장 줄은 서버 앞뒤 로그(같은 장비 · 모든 종류 · 조회 조건 무관). 적재 실패 줄은 그 대상이 아니다
  const stored = row.canonical.storage_status !== 'failed'
  const code = `${row.eventGroup || '—'} / ${row.eventName || '—'}`
  const label = eventLabel(row.eventGroup, row.eventName)
  // 항목 목록: 늘 있는 항목 + 값이 있는 해석 항목(메서드 · 결과 · 알람 …). mono 는 시각 · 경로 · ID 처럼 글자 그대로 읽는 값
  const fields: Field[] = [
    {
      label: '발생 시각',
      value: `${displayFormat.format(new Date(row.eventTime))} ${DISPLAY_TZ}${row.eventTimeSource !== 'raw' ? ' (수집 시각으로 대체)' : ''}`,
      title: `${row.eventTime} UTC`,
      mono: true,
    },
    { label: 'Logger', value: row.logFamily || '—' },
    { label: '로그 유형', value: row.logType || '—' },
    { label: '원문 레벨', value: row.level || '—' },
    { label: '해석 상태', value: valid ? '정상' : row.parseError },
    { label: '파일', value: row.source, mono: true, wide: true },
    { label: '위치(offset)', value: row.offset, mono: true },
    ...Object.entries({
      메서드: row.canonical.method, 결과: row.canonical.result,
      오류: row.canonical.err_text, 사유: row.canonical.reason,
      캐리어: row.canonical.carrier_id, 포트: row.canonical.port_id,
      노드: row.canonical.node, '알람 코드': row.canonical.alarm_code, '알람 이름': row.canonical.alarm_name,
    }).filter(([, value]) => value !== null && value !== '').map(([name, value]): Field => ({ label: name, value: value as string | number })),
  ]

  // body 에 그린다: 전체 관제 무대(container · overflow clip) · 기기 상세 안에서 열어도 화면 전체를 덮게(조상에 갇히지 않게)
  return createPortal(
    <div className="modal-backdrop" onClick={onClose}>
      <section className="log-modal" role="dialog" aria-modal="true" aria-label="로그 상세" onClick={(e) => e.stopPropagation()}>
        <div className="panel-header">
          <h2>로그 상세</h2>
          <button type="button" className="button" onClick={onClose} title="닫기(Esc)">
            닫기
          </button>
        </div>
        <div className="modal-body">
          <div className="ld-head">
            {valid ? <LevelBadge level={row.level} /> : <Badge text="형식 오류" />}
            <span className="ld-device">{row.deviceId}</span>
            <h3>{valid ? (label ?? code) : row.parseError}</h3>
            {valid && label && <span className="ld-code" title="이벤트 그룹 / 이름">{code}</span>}
          </div>
          {row.canonical.failure_reason && <p className="status error">적재 실패 — {row.canonical.failure_reason}</p>}
          <dl className="ld-fields">
            {fields.map((f) => (
              <div key={f.label} className={f.wide ? 'wide' : undefined}>
                <dt>{f.label}</dt>
                <dd className={f.mono ? 'mono' : undefined} title={f.title}>{f.value}</dd>
              </div>
            ))}
          </dl>
          <TimeStageTable row={row} />
          {!detail && !error && <p role="status">상세 내용을 불러오는 중…</p>}
          {error && <p className="status error" role="alert">상세 조회 실패 — {error}</p>}
          {detail && <>
            {/* 문서 타입과 맞으면 아무 말도 붙이지 않는다 — 다를 때만 알린다 */}
            <h3>
              JSON 상세
              {detail.kind !== 'known' && (
                <span className="ld-flag">{detail.kind === 'unknown' ? '문서에 없는 이벤트 종류' : detail.kind === 'invalid' ? '형식 오류' : '문서 타입과 다름'}</span>
              )}
            </h3>
            <pre className="raw-line" tabIndex={0} aria-label="JSON 상세">{detail.row.data === null ? '읽을 수 있는 JSON 객체가 없습니다.' : JSON.stringify(detail.row.data, null, 2)}</pre>
            <h3>원문</h3>
            <pre className="raw-line" tabIndex={0} aria-label="원문">{detail.row.raw ?? '복원하거나 읽을 수 있는 원문이 없습니다.'}</pre>
          </>}
          {stored ? <LogContextTimeline row={row} /> : <>
          <h3>
            조회 결과 안 같은 장비 직전 이벤트
            {noiseHidden && <span className="ld-flag">반복 로그와 주기 로그 빠짐</span>}
          </h3>
          <div className="timeline">
            {timeline.map((r) => (
              <div key={`${r.source}:${r.offset}`}>
                <span
                  className={`dot ${r.parseStatus === 'INVALID' || ['ERROR', 'FATAL'].includes(r.level.toUpperCase()) ? 'red' : r.level.toUpperCase() === 'WARN' ? 'amber' : 'blue'}`}
                />
                <span className="mono">{r.eventTime.slice(11, 23)}</span>
                <span className="category">{r.eventGroup || r.logType}</span>
                <em title={r.searchText}>{r.eventName || r.parseError}</em>
              </div>
            ))}
          </div>
          </>}
        </div>
      </section>
    </div>,
    document.body,
  )
}
