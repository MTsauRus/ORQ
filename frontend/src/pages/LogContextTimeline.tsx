import { useEffect, useRef, useState } from 'react'
import { fetchContext, type StoredLog } from '../api'
import { eventLabel } from '../eventLabels'
import { contextKey, edgeOf, extendContext, popAnchor, pushAnchor, type AnchorRef, type ContextItem, type ContextView } from './logFilters'
import '../styles/log-filters.css'

// DSH-503 장비 통합 타임라인: 고른 줄 기준 같은 장비의 앞 · 뒤 로그를 모든 종류 섞어 시간순으로 보여 준다.
// 조회 조건 · 숨김 보기와 무관하다(서버 /logs/context). 끝에 더 있으면 끝 줄을 기준으로 다시 불러 이어 붙인다.
// 목록의 다른 줄을 누르면 그 줄을 기준으로 다시 불러온다(기준 옮기기). 창 위 원문 · 시각 정보는 처음 고른 줄 그대로다.

const FIRST = 10
const MORE = 20

const clockFormat = new Intl.DateTimeFormat(undefined, {
  hour: '2-digit', minute: '2-digit', second: '2-digit', fractionalSecondDigits: 3, hour12: false,
})

type Side = 'before' | 'after'

function dotClass(r: Pick<ContextItem, 'parseStatus' | 'level'>): string {
  const l = r.level.toUpperCase()
  if (r.parseStatus === 'INVALID' || l === 'ERROR' || l === 'FATAL') return 'red'
  return l === 'WARN' ? 'amber' : 'blue'
}

function Row({ r, anchor, origin, onPick }: { r: ContextItem; anchor?: boolean; origin?: boolean; onPick?: (r: ContextItem) => void }) {
  const label = eventLabel(r.eventGroup, r.eventName)
  const code = r.parseStatus === 'INVALID' ? `형식 오류 · ${r.parseError}` : `${r.eventGroup || '—'} / ${r.eventName || '—'}`
  const cells = (
    <>
      <span className={`dot ${dotClass(r)}`} />
      <span className="mono ctx-time" title={`${r.eventTime} UTC`}>
        {clockFormat.format(new Date(r.eventTime))}
      </span>
      <span className="ctx-type">{r.logType || r.logFamily || '—'}</span>
      <span className={`ctx-level level-${r.level.toLowerCase()}`}>{r.level || '—'}</span>
      <span className="ctx-event">
        {origin && <span className="ctx-origin-tag">처음 고른 줄</span>}
        {label ? <>{label} <span className="mono">{code}</span></> : <span className="mono">{code}</span>}
      </span>
      <em title={r.summary}>{r.summary}</em>
    </>
  )
  return (
    <li className={[anchor && 'ctx-anchor', origin && 'ctx-origin'].filter(Boolean).join(' ') || undefined} aria-current={anchor ? 'true' : undefined}>
      {anchor || !onPick ? (
        <div className="ctx-row" tabIndex={anchor ? -1 : undefined}>{cells}</div>
      ) : (
        <button type="button" className="ctx-row ctx-pick" title="이 줄을 기준으로 앞뒤 보기" onClick={() => onPick(r)}>
          {cells}
        </button>
      )}
    </li>
  )
}

export default function LogContextTimeline({ row }: { row: StoredLog }) {
  // 기준 옮기기 기록. 첫 칸은 처음 고른 줄(상세 창은 줄마다 새로 열리므로 row가 바뀌면 컴포넌트도 새로 만들어진다)
  const [trail, setTrail] = useState<AnchorRef[]>(() => [{ deviceId: row.deviceId, source: row.source, offset: row.offset }])
  const current = trail[trail.length - 1]
  const currentKey = contextKey(current)
  // 기준을 옮겼을 때만 처음 고른 줄을 목록에서 따로 표시한다
  const originKey = trail.length > 1 ? contextKey(trail[0]) : ''
  const [view, setView] = useState<ContextView | null>(null)
  const [error, setError] = useState('')
  const [loading, setLoading] = useState<Side | 'first' | null>('first')
  const inflight = useRef<AbortController | null>(null)
  const list = useRef<HTMLOListElement | null>(null)
  const centered = useRef(false)
  // 기준을 옮기면 누른 버튼이 사라지므로, 새 목록이 뜨면 기준 줄로 포커스를 옮긴다(키보드 · 화면 읽기 흐름 유지)
  const focusAnchor = useRef(false)
  // 불러오기 실패 뒤 같은 기준으로 다시 부르기
  const [retry, setRetry] = useState(0)

  useEffect(() => {
    const ctrl = new AbortController()
    inflight.current = ctrl
    void fetchContext(current, { before: FIRST, after: FIRST }, ctrl.signal)
      .then((v) => !ctrl.signal.aborted && setView(v))
      .catch((e: unknown) => !ctrl.signal.aborted && setError(e instanceof Error ? e.message : '앞뒤 로그를 불러오지 못했습니다.'))
      .finally(() => !ctrl.signal.aborted && setLoading(null))
    return () => ctrl.abort()
    // trail 칸 객체는 기준이 바뀔 때만 새로 생긴다(moveTo가 같은 줄을 거르고, 되돌리기는 기존 칸을 그대로 씀). retry는 다시 시도
  }, [current, retry])

  /** 기준을 바꾸면 목록을 비우고 새로 불러온 뒤 다시 가운데 맞춤 */
  function moveTo(next: AnchorRef[]) {
    if (contextKey(next[next.length - 1]) === currentKey) return
    inflight.current?.abort()
    setView(null)
    setError('')
    setLoading('first')
    centered.current = false
    focusAnchor.current = true
    setTrail(next)
  }

  function reload() {
    setError('')
    setLoading('first')
    centered.current = false
    setRetry((n) => n + 1)
  }

  // 처음 불러왔을 때만 기준 줄을 목록 가운데로(더 보기로 앞에 붙여도 보던 자리를 옮기지 않는다)
  useEffect(() => {
    const el = list.current
    if (!view || !el || centered.current) return
    const anchor = el.querySelector<HTMLElement>('.ctx-anchor')
    if (anchor) el.scrollTop = Math.max(0, anchor.offsetTop - (el.clientHeight - anchor.offsetHeight) / 2)
    centered.current = true
    if (focusAnchor.current) {
      anchor?.querySelector<HTMLElement>('.ctx-row')?.focus({ preventScroll: true })
      focusAnchor.current = false
    }
  }, [view])

  async function more(side: Side) {
    if (!view) return
    inflight.current?.abort()
    const ctrl = new AbortController()
    inflight.current = ctrl
    setLoading(side)
    setError('')
    try {
      const next = await fetchContext(edgeOf(view, side), side === 'before' ? { before: MORE, after: 0 } : { before: 0, after: MORE }, ctrl.signal)
      if (!ctrl.signal.aborted) setView((v) => (v ? extendContext(v, next, side) : v))
    } catch (e) {
      if (!ctrl.signal.aborted) setError(e instanceof Error ? e.message : '더 불러오지 못했습니다.')
    } finally {
      if (!ctrl.signal.aborted) setLoading(null)
    }
  }

  return (
    <section className="ctx" aria-label="같은 장비 앞뒤 로그">
      <h3>같은 장비 앞뒤 로그</h3>

      {trail.length > 1 && (
        <div className="ctx-moved" role="status">
          <span>
            기준 줄을 옮김{view ? <> <span className="mono">{clockFormat.format(new Date(view.anchor.eventTime))}</span> {view.anchor.logType || view.anchor.logFamily}</> : null}. 위 항목은 처음 고른 줄
          </span>
          <button type="button" className="text-button" onClick={() => moveTo(popAnchor(trail))}>이전 기준으로</button>
          {trail.length > 2 && (
            <button type="button" className="text-button" onClick={() => moveTo(trail.slice(0, 1))}>처음 고른 줄로</button>
          )}
        </div>
      )}
      {loading === 'first' && <p role="status">앞뒤 로그를 불러오는 중…</p>}
      {error && (
        <p className="status error" role="alert">
          앞뒤 로그 — {error}
          {!view && (
            <button type="button" className="text-button" onClick={reload}>다시 시도</button>
          )}
        </p>
      )}
      {view && (
        <>
          {view.moreBefore && (
            <button type="button" className="text-button ctx-more" disabled={loading !== null} onClick={() => void more('before')}>
              {loading === 'before' ? '불러오는 중…' : `이전 ${MORE}건 더 보기`}
            </button>
          )}
          {!view.moreBefore && <p className="ctx-edge">24시간 안에 앞선 로그 없음</p>}
          <ol className="ctx-list" ref={list}>
            {view.before.map((r) => <Row key={contextKey(r)} r={r} origin={contextKey(r) === originKey} onPick={(p) => moveTo(pushAnchor(trail, p))} />)}
            <Row r={view.anchor} anchor />
            {view.after.map((r) => <Row key={contextKey(r)} r={r} origin={contextKey(r) === originKey} onPick={(p) => moveTo(pushAnchor(trail, p))} />)}
          </ol>
          {view.moreAfter && (
            <button type="button" className="text-button ctx-more" disabled={loading !== null} onClick={() => void more('after')}>
              {loading === 'after' ? '불러오는 중…' : `이후 ${MORE}건 더 보기`}
            </button>
          )}
          {!view.moreAfter && <p className="ctx-edge">24시간 안에 뒤 로그 없음</p>}
          <p className="ctx-count">
            앞 {view.before.length.toLocaleString()}건, 뒤 {view.after.length.toLocaleString()}건
          </p>
        </>
      )}
    </section>
  )
}
