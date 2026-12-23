import { useEffect, useState } from 'react'
import LevelBadge from '../components/LevelBadge'
import { searchLogs, toStoredLog, type StoredLog } from '../api'
import { partAlarmCodes, partLogTypes } from '../map/oht3d/ohtPartLogs'
import type { OhtPartId } from '../map/oht3d/ohtParts'
import type { LogLevel } from '../types/log-row'
import LogDetailModal from './LogDetailModal'

// DSH-514 OHT 상세 — 고른 차량의 최근 로그. 기존 로그 검색 API(POST /api/v1/logs/search)에 장비 ID · 기간 · 레벨 조건만 넣어 부르고,
// 줄을 누르면 로그 조회 화면과 같은 상세 창(LogDetailModal)을 연다. 더 찾을 때는 로그 조회 화면으로 넘긴다(새 검색 기능을 만들지 않는다).
// 차량 ID와 로그 device_id가 같은 장비라는 근거가 없으면(가짜 차량) 조회하지 않는다.
// DSH-521: 부품을 고르면 그 부품의 이벤트 종류(ohtPartLogs.ts 잠정 대응표)만 서버에서 거른다(types). 고르지 않으면 기기 전체.
// DSH-531: 부품을 고르면 그 부품 알람(ALM/ALARM, 코드별)도 따로 찾아 합친다 — 판정 근거의 알람 ERROR 줄이 부품 로그에 없던 문제.

const RANGES = [
  { id: '15m', label: '최근 15분', ms: 15 * 60_000 },
  { id: '1h', label: '최근 1시간', ms: 3_600_000 },
  { id: '6h', label: '최근 6시간', ms: 6 * 3_600_000 },
  { id: '24h', label: '최근 24시간', ms: 24 * 3_600_000 },
] as const
const LEVELS: (LogLevel | '')[] = ['', 'ERROR', 'WARN', 'INFO', 'DEBUG']
const LIMIT = 30
/** 같은 조건 자동 갱신 간격(저장된 로그 — 새 줄을 위에 반영) */
const REFRESH_MS = 5_000

type State =
  | { kind: 'loading' }
  | { kind: 'error'; message: string }
  | { kind: 'ready'; rows: StoredLog[]; mismatched: number; from: string; to: string }
/** 어느 조건의 결과인지(조건이 바뀌면 새 결과가 올 때까지 '불러오는 중') */
type Loaded = State & { key: string }

const iso = (t: number) => new Date(t).toISOString().replace(/\.\d{3}Z$/, 'Z')
const timeFormat = new Intl.DateTimeFormat(undefined, { month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false })

export default function VehicleRecentLogs({
  deviceId,
  partId = null,
  linked,
  mock,
  onOpenLogs,
}: {
  deviceId: string
  /** 고른 부품(없으면 기기 전체) */
  partId?: OhtPartId | null
  /** 차량 ID = 로그 device_id(같은 장비)인지 */
  linked: boolean
  /** 개발용 가짜 차량(연결했으면 '개발용 연결'로 표시) */
  mock: boolean
  onOpenLogs?: (deviceId: string) => void
}) {
  const [range, setRange] = useState<(typeof RANGES)[number]['id']>('1h')
  const [level, setLevel] = useState<LogLevel | ''>('')
  const [reload, setReload] = useState(0)
  const [loaded, setLoaded] = useState<Loaded | null>(null)
  const key = `${deviceId}|${partId ?? ''}|${range}|${level}|${reload}`
  const state: State = loaded && loaded.key === key ? loaded : { kind: 'loading' }
  const [detail, setDetail] = useState<StoredLog | null>(null)
  /** 자동 갱신 차례 — key 에 넣지 않아 갱신하는 동안 '불러오는 중'으로 바뀌지 않는다 */
  const [tick, setTick] = useState(0)
  useEffect(() => {
    if (!linked) return
    const t = window.setInterval(() => {
      if (document.visibilityState === 'visible') setTick((n) => n + 1)
    }, REFRESH_MS)
    return () => window.clearInterval(t)
  }, [linked])

  useEffect(() => {
    if (!linked) return
    const ac = new AbortController()
    const ms = RANGES.find((r) => r.id === range)!.ms
    const to = Math.floor(Date.now() / 1000) * 1000
    const from = iso(to - ms)
    const types = partLogTypes(partId)
    const base = { from, to: iso(to), limit: LIMIT, device_ids: [deviceId], ...(level ? { levels: [level] } : {}) }
    const queries = [
      searchLogs({ ...base, ...(types ? { types } : {}), noise: 'exclude' }, ac.signal),
      // 부품 알람(코드마다 한 번 — 검색 조건은 '그리고'라 코드 여럿을 한 번에 못 거른다)
      ...partAlarmCodes(partId).map((code) => searchLogs({ ...base, types: ['ALM/ALARM'], alarm_code: code, noise: 'include' }, ac.signal)),
    ]
    Promise.all(queries)
      .then((results) => {
        const seen = new Set<string>()
        const all = results
          .flatMap((res) => res.rows.map(toStoredLog))
          .filter((r) => {
            const k = `${r.source}|${r.offset}`
            if (seen.has(k)) return false
            seen.add(k)
            return true
          })
          .sort((a, b) => (a.eventTime < b.eventTime ? 1 : a.eventTime > b.eventTime ? -1 : 0))
          .slice(0, LIMIT)
        // 서버가 장비 조건을 지켰는지 한 번 더 — 다른 장비 줄은 이 차량 로그로 보여 주지 않는다
        const rows = all.filter((r) => r.deviceId === deviceId)
        setLoaded({ key, kind: 'ready', rows, mismatched: all.length - rows.length, from, to: iso(to) })
      })
      .catch((e: unknown) => {
        if (ac.signal.aborted) return
        // 자동 갱신 실패는 받아 둔 줄을 그대로 둔다
        setLoaded((prev) => (prev?.key === key && prev.kind === 'ready' ? prev : { key, kind: 'error', message: e instanceof Error ? e.message : String(e) }))
      })
    return () => ac.abort()
  }, [deviceId, partId, linked, range, level, key, tick])

  if (!linked) {
    return (
      <div className="vd-logs">
        <p className="vd-empty">
          {mock
            ? '개발용 기기에는 저장 로그를 연결하지 않습니다.'
            : '이 기기의 저장 로그 연결을 확인할 수 없습니다.'}
        </p>
      </div>
    )
  }

  return (
    <div className="vd-logs">
      {mock && <p className="vd-dev-note">개발용 연결 · 같은 ID의 저장 로그</p>}
      <div className="vd-log-filters">
        <select aria-label="기간" value={range} onChange={(e) => setRange(e.target.value as typeof range)}>
          {RANGES.map((r) => (
            <option key={r.id} value={r.id}>
              {r.label}
            </option>
          ))}
        </select>
        <select aria-label="레벨" value={level} onChange={(e) => setLevel(e.target.value as LogLevel | '')}>
          {LEVELS.map((l) => (
            <option key={l || 'all'} value={l}>
              {l || '전체 레벨'}
            </option>
          ))}
        </select>
      </div>
      {state.kind === 'loading' && <p className="vd-empty" role="status">로그를 불러오는 중…</p>}
      {state.kind === 'error' && (
        <p className="vd-empty error" role="status" title={state.message}>
          로그를 불러오지 못했습니다.{' '}
          <button type="button" className="text-button" onClick={() => setReload((n) => n + 1)}>
            다시 시도
          </button>
        </p>
      )}
      {state.kind === 'ready' && state.rows.length === 0 && <p className="vd-empty">이 기간에 {partId ? '이 부품의 ' : '이 차량의 '}로그가 없습니다{level ? `(${level})` : ''}.</p>}
      {state.kind === 'ready' && state.rows.length > 0 && (
        <ul className="vd-log-list">
          {state.rows.map((r) => (
            <li key={`${r.source}|${r.offset}`}>
              {/* DSH-524: 레벨을 맨 앞에 색 배지로(로그 조회 결과 표와 같은 배지) */}
              <button type="button" className="vd-log" onClick={() => setDetail(r)}>
                <LevelBadge level={r.level} />
                <span className="vd-log-time">{timeFormat.format(new Date(r.eventTime))}</span>
                <span className="vd-log-name">
                  {r.eventGroup}/{r.eventName}
                </span>
              </button>
            </li>
          ))}
        </ul>
      )}
      {state.kind === 'ready' && state.mismatched > 0 && <p className="vd-note">다른 장비 줄 {state.mismatched}건 제외</p>}
      {onOpenLogs && (
        <button type="button" className="button vd-wide" onClick={() => onOpenLogs(deviceId)}>
          로그 조회 화면에서 보기
        </button>
      )}
      {detail && state.kind === 'ready' && (
        <LogDetailModal key={`${detail.source}|${detail.offset}`} row={detail} rows={state.rows} noiseHidden onClose={() => setDetail(null)} />
      )}
    </div>
  )
}
