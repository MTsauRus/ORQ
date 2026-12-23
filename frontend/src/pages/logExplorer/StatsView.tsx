import { useLayoutEffect, useRef, useState, type KeyboardEvent, type MouseEvent } from 'react'
import { statsRetryable, type LogStats, type StatsState } from './logStats.ts'
import type { Track } from './logQuery.ts'

// DSH-526 FE-5 요약 지표 · FE-6 시간대별 분포. 값은 DSH-525 정확 집계 API에서만 온다.
// 준비 중 · 로딩 · 실패 · 0건 · 정상을 구분하고, 그 밖의 경우에는 숫자를 그리지 않는다(불러온 목록으로 세지 않음).

const nf = new Intl.NumberFormat()
const timeFmt = new Intl.DateTimeFormat(undefined, { hour: '2-digit', minute: '2-digit', hour12: false })
const dayTimeFmt = new Intl.DateTimeFormat(undefined, { month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', hour12: false })

function MockBadge() {
  return <span className="lx-mock" title="VITE_LOG_STATS=mock(개발 서버 전용). 지어낸 값이라 실제 로그와 관계없어요">개발용 Mock — 실제 수치 아님</span>
}

function StateNote({ state, onRetry }: { state: StatsState; onRetry: () => void }) {
  if (state.kind === 'unavailable') return <span className="lx-stat-note">집계 꺼짐</span>
  if (state.kind === 'idle') return <span className="lx-stat-note">검색을 누르세요</span>
  if (state.kind === 'loading') return <span className="lx-stat-note" role="status">집계 중…</span>
  if (state.kind === 'error') return (
    <span className="lx-stat-note err" role="alert">
      {state.message} {statsRetryable(state.reason) && <button type="button" className="text-button" onClick={onRetry}>다시 시도</button>}
    </span>
  )
  return null
}

export function SummaryCards({ state, track, onRetry }: { state: StatsState; track: Track; onRetry: () => void }) {
  const s = state.kind === 'done' ? state.stats : null
  const failed = track === 'failed'
  const cards: { label: string; value: number | null; tone?: 'err' }[] = failed
    ? [{ label: '전체 적재 실패 수', value: s ? s.total : null }, { label: '실패 장비 수', value: s ? s.devices.length : null }]
    : [{ label: '전체 로그 수', value: s ? s.total : null }, { label: '오류 로그 수', value: s ? (s.errors ?? null) : null, tone: 'err' }, { label: '조회 장비 수', value: s ? s.devices.length : null }]
  return (
    <section className="lx-summary" aria-label="요약 지표">
      <div className="lx-cards">
        {cards.map((c) => (
          <div key={c.label} className={`lx-card${s ? '' : ' pending'}`}>
            <span className="lx-card-label">{c.label}</span>
            {s && c.value !== null
              ? <strong className={c.tone === 'err' && c.value > 0 ? 'err' : ''}>{nf.format(c.value)}</strong>
              : <strong className="lx-card-wait" aria-label="값 없음">{state.kind === 'loading' ? <span className="lx-skel" /> : '—'}</strong>}
          </div>
        ))}
        {failed && s?.reasons && (
          <div className="lx-card lx-reasons">
            <span className="lx-card-label">실패 사유별</span>
            {s.reasons.length ? (
              <ul>{s.reasons.map((r) => <li key={r.reason}><span className="mono">{r.reason}</span><b>{nf.format(r.total)}</b></li>)}</ul>
            ) : <span className="lx-stat-note">없음</span>}
          </div>
        )}
      </div>
      <div className="lx-summary-foot">
        <StateNote state={state} onRetry={onRetry} />
        {s?.mock && <MockBadge />}
      </div>
    </section>
  )
}

export function TimelineChart({ state, track, onPick, onRetry }: {
  state: StatsState
  track: Track
  /** 막대 구간으로 검색 기간을 좁힌다(UTC ISO) */
  onPick: (fromIso: string, toIso: string) => void
  onRetry: () => void
}) {
  const s = state.kind === 'done' ? state.stats : null
  return (
    <section className="panel lx-chart-panel" aria-label="시간대별 로그 분포">
      <div className="panel-header">
        <h2>시간대별 로그 분포</h2>
        <div className="lx-legend" aria-hidden={!s}>
          <span><i className="lx-sw total" />{track === 'failed' ? '적재 실패' : '전체 로그'}</span>
          {track !== 'failed' && <span><i className="lx-sw errors" />오류 로그</span>}
          {s?.mock && <MockBadge />}
        </div>
      </div>
      <div className="panel-body">
        {s && s.total > 0 ? <Bars stats={s} onPick={onPick} />
          : s ? <div className="lx-chart-empty">조건에 맞는 로그가 없어요(0건)</div>
          : <div className={`lx-chart-empty${state.kind === 'loading' ? ' loading' : ''}`}><StateNote state={state} onRetry={onRetry} /></div>}
      </div>
    </section>
  )
}

function Bars({ stats, onPick }: { stats: LogStats; onPick: (fromIso: string, toIso: string) => void }) {
  const wrap = useRef<HTMLDivElement>(null)
  const [width, setWidth] = useState(600)
  const [active, setActive] = useState<number | null>(null)
  useLayoutEffect(() => {
    const el = wrap.current
    if (!el) return
    const ro = new ResizeObserver(() => setWidth(Math.max(240, el.clientWidth)))
    ro.observe(el)
    setWidth(Math.max(240, el.clientWidth))
    return () => ro.disconnect()
  }, [])
  const b = stats.buckets
  const H = width < 520 ? 140 : 170
  const left = 44
  const right = 8
  const top = 8
  const bottom = 22
  const plotW = width - left - right
  const plotH = H - top - bottom
  const max = Math.max(1, ...b.map((x) => x.total))
  const nice = niceMax(max)
  const bw = plotW / b.length
  const multiDay = Date.parse(stats.to) - Date.parse(stats.from) > 24 * 3_600_000
  const fmt = multiDay ? dayTimeFmt : timeFmt
  const labelEvery = Math.max(1, Math.ceil(b.length / Math.max(2, Math.floor(plotW / (multiDay ? 86 : 52)))))
  const y = (v: number) => top + plotH - (v / nice) * plotH

  const pick = (e: MouseEvent<SVGSVGElement>) => {
    const rect = e.currentTarget.getBoundingClientRect()
    const i = Math.floor(((e.clientX - rect.left) - left) / bw)
    setActive(i >= 0 && i < b.length ? i : null)
  }
  const onKey = (e: KeyboardEvent<SVGSVGElement>) => {
    if (e.key === 'ArrowRight') { e.preventDefault(); setActive((i) => Math.min(b.length - 1, (i ?? -1) + 1)) }
    if (e.key === 'ArrowLeft') { e.preventDefault(); setActive((i) => Math.max(0, (i ?? b.length) - 1)) }
    if (e.key === 'Escape') setActive(null)
  }
  const cur = active !== null ? b[active] : null
  return (
    <div className="lx-chart" ref={wrap} onMouseLeave={() => setActive(null)}
      onBlur={(e) => { if (!e.currentTarget.contains(e.relatedTarget as Node | null)) setActive(null) }}>
      <svg width={width} height={H} role="img" tabIndex={0} aria-label={`시간대별 로그 ${b.length}칸. 좌우 화살표로 칸을 옮기면 건수가 보여요`}
        onMouseMove={pick} onKeyDown={onKey}>
        {[0, 0.5, 1].map((t) => (
          <g key={t}>
            <line x1={left} x2={width - right} y1={y(nice * t)} y2={y(nice * t)} className="lx-grid" />
            <text x={left - 6} y={y(nice * t) + 3} className="lx-axis" textAnchor="end">{compact(nice * t)}</text>
          </g>
        ))}
        {b.map((x, i) => {
          const bx = left + i * bw + Math.min(1, bw * 0.15)
          const w = Math.max(1, bw - Math.min(2, bw * 0.3))
          return (
            <g key={x.start} className={active === i ? 'on' : ''}>
              <rect x={bx} y={y(x.total)} width={w} height={top + plotH - y(x.total)} className="lx-bar total" />
              {x.errors !== undefined && x.errors > 0 && <rect x={bx} y={y(x.errors)} width={w} height={top + plotH - y(x.errors)} className="lx-bar errors" />}
              {i % labelEvery === 0 && <text x={bx} y={H - 6} className="lx-axis">{fmt.format(new Date(x.start))}</text>}
            </g>
          )
        })}
      </svg>
      {cur && (
        <div className="lx-tip" role="status" style={{ left: Math.min(width - 190, Math.max(0, left + (active ?? 0) * bw - 60)) }}>
          <span className="mono">{dayTimeFmt.format(new Date(cur.start))} ~ {timeFmt.format(new Date(cur.end))}</span>
          <span>{stats.track === 'failed' ? '적재 실패' : '전체'} <b>{nf.format(cur.total)}</b></span>
          {cur.errors !== undefined && <span>오류 <b className={cur.errors > 0 ? 'err' : ''}>{nf.format(cur.errors)}</b></span>}
          <button type="button" className="text-button" onMouseDown={(e) => e.preventDefault()} onClick={() => onPick(cur.start, cur.end)}>이 구간으로 검색</button>
        </div>
      )}
    </div>
  )
}

function niceMax(v: number): number {
  const p = 10 ** Math.floor(Math.log10(v))
  for (const m of [1, 2, 2.5, 5, 10]) if (m * p >= v) return m * p
  return 10 * p
}

function compact(v: number): string {
  if (v >= 1_000_000) return `${+(v / 1_000_000).toFixed(1)}M`
  if (v >= 1_000) return `${+(v / 1_000).toFixed(1)}k`
  return String(Math.round(v))
}
