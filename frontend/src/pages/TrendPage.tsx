import { useCallback, useEffect, useMemo, useState } from 'react'
import { SelectField, TextField } from '../components/Fields'
import type { LogLevel } from '../types/log-row'
import type { LogSearchRequestDto } from '../types/log-contract'
import { DEVICE_ID_PATTERN, RANGE_PRESETS, type RangePreset } from './logExplorer/logQuery'
import { fetchStats, statsError, type StatsDevice, type StatsState } from './logExplorer/logStats'
import { SummaryCards, TimelineChart } from './logExplorer/StatsView'
import '../styles/log-explorer.css'

// 로그 추이: DSH-525 정확 집계 API(POST /api/v1/logs/search/stats)로 고른 기간의 전체 · 오류 로그 수 · 시간대별 분포 · 장비별 순위를 보인다.
// 조건은 조회 기간 · 장비(비우면 전체) · 로그 레벨. 고르면 바로 다시 집계한다. 숫자는 근사 없이 서버 집계 그대로(실패면 그리지 않는다).
// 막대를 누르면 그 구간, 장비 순위를 누르면 그 장비를 로그 조회 화면에서 연다.
// DSH-531: 3초마다 '지금'까지 다시 집계해 로그 수가 실시간으로 늘어난다(앞 결과는 다시 집계하는 동안에도 그대로).

type Preset = Exclude<RangePreset, 'custom'>
const RANGE_OPTIONS = RANGE_PRESETS.map((p) => ({ value: p.value, label: p.label }))
const LEVEL_OPTIONS: { value: LogLevel | ''; label: string }[] = [
  { value: '', label: '전체 레벨' },
  { value: 'FATAL', label: 'FATAL' },
  { value: 'ERROR', label: 'ERROR' },
  { value: 'WARN', label: 'WARN' },
  { value: 'INFO', label: 'INFO' },
  { value: 'DEBUG', label: 'DEBUG' },
]
/** 장비 순위 줄 수 */
const TOP_DEVICES = 10
/** 자동 갱신 간격(앞 집계가 끝난 뒤부터 잼) */
const LIVE_REFRESH_MS = 3000
const nf = new Intl.NumberFormat()
const iso = (t: number) => new Date(t).toISOString().replace('.000Z', 'Z')

interface Cond {
  preset: Preset
  device: string
  level: LogLevel | ''
  /** 다시 집계를 누른 횟수 */
  n: number
}

/** 장비 순위(오류 많은 순, 같으면 전체 많은 순) */
function topDevices(devices: readonly StatsDevice[], limit = TOP_DEVICES): StatsDevice[] {
  return [...devices].sort((a, b) => (b.errors ?? 0) - (a.errors ?? 0) || b.total - a.total || a.deviceId.localeCompare(b.deviceId, undefined, { numeric: true })).slice(0, limit)
}

export default function TrendPage({ onOpenLogs }: { onOpenLogs: (deviceId: string, fromIso: string, toIso: string) => void }) {
  const [cond, setCond] = useState<Cond>({ preset: '1h', device: '', level: '', n: 0 })
  const [deviceText, setDeviceText] = useState('')
  const [state, setState] = useState<{ for: Cond; s: StatsState; from: string; to: string } | null>(null)
  const deviceInvalid = deviceText.trim() !== '' && !DEVICE_ID_PATTERN.test(deviceText.trim())

  // 장비 칸: 입력을 멈추면(0.4초) 적용 — 형식이 맞을 때만
  useEffect(() => {
    const id = deviceText.trim()
    if (id && !DEVICE_ID_PATTERN.test(id)) return
    const t = window.setTimeout(() => setCond((c) => (c.device === id ? c : { ...c, device: id })), 400)
    return () => window.clearTimeout(t)
  }, [deviceText])

  // 자동 갱신: 집계가 끝나고 LIVE_REFRESH_MS 뒤 '지금'까지 다시 집계한다(요청이 겹치지 않게 끝난 뒤에만 예약).
  // 다시 집계하는 동안에도 앞 결과를 그대로 보여 숫자가 깜박이지 않는다(state.for 는 조건만 비교).
  const [tick, setTick] = useState(0)
  useEffect(() => {
    const ac = new AbortController()
    let timer = 0
    const ms = RANGE_PRESETS.find((p) => p.value === cond.preset)!.ms
    const to = Math.floor(Date.now() / 1000) * 1000
    const range = { from: iso(to - ms), to: iso(to) }
    const search: LogSearchRequestDto = {
      ...range, limit: 1,
      ...(cond.device ? { device_ids: [cond.device] } : {}),
      ...(cond.level ? { levels: [cond.level] } : {}),
      noise: 'include',
    }
    fetchStats(search, 'stored', ac.signal)
      .then((s) => {
        setState({ for: cond, s: { kind: 'done', stats: s }, ...range })
        if (!ac.signal.aborted) timer = window.setTimeout(() => setTick((t) => t + 1), LIVE_REFRESH_MS)
      })
      .catch((e: unknown) => {
        if (ac.signal.aborted) return
        setState({ for: cond, s: statsError(e), ...range })
        timer = window.setTimeout(() => setTick((t) => t + 1), LIVE_REFRESH_MS)
      })
    return () => {
      ac.abort()
      window.clearTimeout(timer)
    }
  }, [cond, tick])

  const current = state && state.for === cond ? state : null
  const s: StatsState = current?.s ?? { kind: 'loading' }
  const retry = useCallback(() => setCond((c) => ({ ...c, n: c.n + 1 })), [])
  const top = useMemo(() => (current?.s.kind === 'done' ? topDevices(current.s.stats.devices) : []), [current])

  return (
    <div className="lx-page trend-page">
      <div className="trend-filters">
        <SelectField label="조회 기간" value={cond.preset} onChange={(v) => setCond((c) => ({ ...c, preset: v as Preset }))} options={RANGE_OPTIONS} width={140} />
        <TextField label="장비" value={deviceText} onChange={setDeviceText} placeholder="장비 ID (비우면 전체)" width={200} />
        <SelectField label="로그 레벨" value={cond.level} onChange={(v) => setCond((c) => ({ ...c, level: v as LogLevel | '' }))} options={LEVEL_OPTIONS} width={130} />
        <button type="button" className="button" onClick={retry} disabled={s.kind === 'loading'}>다시 집계</button>
        {deviceInvalid && <span className="trend-note error" role="alert">장비 ID 형식이 아니에요</span>}
      </div>

      <SummaryCards state={s} track="stored" onRetry={retry} />
      <TimelineChart state={s} track="stored" onRetry={retry} onPick={(from, to) => onOpenLogs(cond.device, from, to)} />

      {!cond.device && (
        <section className="panel trend-devices" aria-label="장비 순위">
          <div className="panel-header">
            <h2>장비 순위</h2>
            <span className="trend-note">오류 로그 많은 순, 상위 {TOP_DEVICES}대</span>
          </div>
          {s.kind === 'done' && top.length > 0 ? (
            <div className="table-scroll">
              <table className="logs-table">
                <thead>
                  <tr><th>장비</th><th>전체 로그</th><th>오류 로그</th><th>마지막 오류</th></tr>
                </thead>
                <tbody>
                  {top.map((d) => (
                    <tr key={d.deviceId} tabIndex={0} onClick={() => current && onOpenLogs(d.deviceId, current.from, current.to)}
                      onKeyDown={(e) => e.key === 'Enter' && current && onOpenLogs(d.deviceId, current.from, current.to)}>
                      <td className="vehicle-cell">{d.deviceId}</td>
                      <td className="mono">{nf.format(d.total)}</td>
                      <td className={`mono${d.errors ? ' trend-err' : ''}`}>{nf.format(d.errors ?? 0)}</td>
                      <td className="mono">{d.lastErrorAt ? new Date(d.lastErrorAt).toLocaleString() : '—'}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          ) : (
            s.kind === 'done' && <p className="trend-note trend-empty">조건에 맞는 장비가 없어요.</p>
          )}
        </section>
      )}
    </div>
  )
}
