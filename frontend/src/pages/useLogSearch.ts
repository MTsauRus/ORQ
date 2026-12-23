import { useEffect, useRef, useState, type FormEvent } from 'react'
import {
  ApiError,
  fetchLogs,
  fetchSummary,
  type LogPage,
  type LogQuery,
  type LogSummary,
  type NoiseFilter,
} from '../api'
import { resolveDeviceId } from '../devices/deviceIdInput'
import { useDeviceIds } from '../devices/useDeviceIds'
import { EMPTY_FILTERS, type LogFilters } from './logFilters'

// DSH-511 전체/장비별 조회를 DSH-513 화면에서 사용한다. 저장 · API는 UTC 기준이고,
// DSH-519: 입력 폼과 표시 시각은 브라우저 시간대(한국에서는 Asia/Seoul)로 쓴다. API로 보낼 때만 UTC로 바꾼다.
// 상단 현황 · 사이드바 상태도 이 결과를 쓴다.
// BUF-304: 목록은 기본으로 반복 · 주기 로그를 숨긴다(noise=exclude).
// DSH-520: 장비 입력은 조회할 때 장비 ID로 바꾼다(5 → OHT-0005). 바꾼 값을 입력란에도 넣는다.
// DSH-503: 분류 조건(로그 종류 · 레벨 · 그룹 · 오류만)은 서버에서 거른다. 기간 통계 · 숨김 요약은 이 조건을 받지 않는다.

export const DEFAULT_DEVICE = ''
/** 화면 기본 보기. 서버 API의 기본(include)과 다르다 */
export const DEFAULT_NOISE: NoiseFilter = 'exclude'
export const DISPLAY_TZ = Intl.DateTimeFormat().resolvedOptions().timeZone

export type SearchState =
  | { kind: 'idle' }
  | { kind: 'loading' }
  | { kind: 'error'; message: string }
  | { kind: 'done'; page: LogPage; summary: LogSummary | null; statsMessage: string }

/** 마지막 조회 API 응답(성공 여부와 받은 시각). 실제 응답만 기록한다. */
export interface ApiContact {
  ok: boolean
  at: Date
}

export interface QueryInput {
  deviceId: string
  /** datetime-local 값(브라우저 시간대로 읽음) */
  from: string
  to: string
}

/** datetime-local 값(초 단위)을 브라우저 시간대로 읽어 UTC ISO 문자열로(API 요청용). */
export function inputToUtcIso(value: string): string | null {
  if (!value) return null
  const withSeconds = value.length === 16 ? `${value}:00` : value
  // 시간대 표시가 없는 날짜·시각 문자열은 브라우저 시간대로 해석된다.
  const d = new Date(withSeconds)
  return Number.isNaN(d.getTime()) ? null : d.toISOString().replace('.000Z', 'Z')
}

const two = (n: number) => String(n).padStart(2, '0')

/** 시각을 브라우저 시간대의 datetime-local 값(초 단위)으로 */
export function toLocalInput(d: Date): string {
  return `${d.getFullYear()}-${two(d.getMonth() + 1)}-${two(d.getDate())}T${two(d.getHours())}:${two(d.getMinutes())}:${two(d.getSeconds())}`
}

function lastHour(): { from: string; to: string } {
  const to = new Date(Math.ceil(Date.now() / 60_000) * 60_000 + 60_000)
  return { from: toLocalInput(new Date(to.getTime() - 3_600_000)), to: toLocalInput(to) }
}

export const displayFormat = new Intl.DateTimeFormat(undefined, {
  year: 'numeric',
  month: '2-digit',
  day: '2-digit',
  hour: '2-digit',
  minute: '2-digit',
  second: '2-digit',
  fractionalSecondDigits: 3,
  hour12: false,
})

/** 화면별 시작 조건. 오류 모아보기(DSH-522)는 레벨 조건 · 숨김 끔 · 기간 통계 없음으로 쓴다 */
export interface LogSearchOptions {
  filters?: LogFilters
  noise?: NoiseFilter
  /** 기간 통계(/logs/summary)를 함께 부를지(기본 true) */
  summary?: boolean
}

export function useLogSearch(options: LogSearchOptions = {}) {
  const initial = lastHour()
  const [deviceId, setDeviceId] = useState(DEFAULT_DEVICE)
  const [from, setFrom] = useState(initial.from)
  const [to, setTo] = useState(initial.to)
  const [limit, setLimit] = useState(100)
  const [text, setText] = useState('')
  const [storage, setStorage] = useState<'stored' | 'failed'>('stored')
  const [noise, setNoise] = useState<NoiseFilter>(options.noise ?? DEFAULT_NOISE)
  const [filters, setFilters] = useState<LogFilters>(options.filters ?? EMPTY_FILTERS)
  const withSummary = options.summary ?? true
  const [state, setState] = useState<SearchState>({ kind: 'idle' })
  const [contact, setContact] = useState<ApiContact | null>(null)
  const devices = useDeviceIds()
  const inflight = useRef<AbortController | null>(null)
  const submitted = useRef<LogQuery | null>(null)
  useEffect(() => () => inflight.current?.abort(), [])

  async function search(e?: FormEvent, override?: QueryInput, noiseOverride?: NoiseFilter, filtersOverride?: LogFilters) {
    e?.preventDefault()
    inflight.current?.abort()
    const q0 = override ?? { deviceId, from, to }
    const fromIso = inputToUtcIso(q0.from)
    const toIso = inputToUtcIso(q0.to)
    if (!fromIso || !toIso) {
      setState({ kind: 'error', message: '시작 · 끝 시각을 모두 입력하세요.' })
      return
    }
    const duration = Date.parse(toIso) - Date.parse(fromIso)
    if (duration <= 0 || duration > 7 * 24 * 3_600_000 || !Number.isInteger(limit) || limit < 1 || limit > 500) {
      setState({ kind: 'error', message: '기간은 시작보다 늦은 끝 시각까지 최대 7일, 행 수는 1~500으로 지정하세요.' })
      return
    }
    const ctrl = new AbortController()
    inflight.current = ctrl
    setState({ kind: 'loading' })
    const resolvedDevice = resolveDeviceId(q0.deviceId, devices.state.kind === 'done' ? devices.state.ids : [])
    setDeviceId(resolvedDevice)
    const q = { deviceId: resolvedDevice, from: fromIso, to: toIso, limit, noise: noiseOverride ?? noise, text, storage, filters: filtersOverride ?? filters }
    submitted.current = q
    try {
      // Search supports 7 days. The existing summary endpoint retains its 24-hour contract.
      const canSummarize = withSummary && storage === 'stored' && duration <= 24 * 3_600_000
      const [page, summary] = await Promise.allSettled([
        fetchLogs(q, ctrl.signal),
        canSummarize ? fetchSummary(q, ctrl.signal) : Promise.resolve(null),
      ])
      if (ctrl.signal.aborted) return
      if (page.status === 'rejected') throw page.reason
      setState({
        kind: 'done', page: page.value,
        summary: summary.status === 'fulfilled' ? summary.value : null,
        statsMessage: storage === 'failed' ? '적재 실패 로그는 별도로 보관됩니다. 기간 통계는 정상 저장 로그만 대상으로 합니다.'
          : !withSummary ? ''
          : !canSummarize ? '기간 전체 통계는 24시간 이하 구간에서 제공합니다. 검색 결과는 선택한 기간 전체를 대상으로 합니다.'
          : summary.status === 'rejected' ? '검색은 완료했지만 기간 통계를 불러오지 못했습니다.' : '',
      })
      setContact({ ok: true, at: new Date() })
    } catch (err) {
      if (ctrl.signal.aborted) return
      const message =
        err instanceof ApiError
          ? `${err.status} ${err.code}: ${err.message}`
          : err instanceof Error ? err.message : '서버에 연결하지 못했습니다. 수집 서버가 실행 중인지 확인하세요.'
      setState({ kind: 'error', message })
      // 4xx는 서버가 응답한 것(입력 오류), 그 밖은 응답 없음으로 본다.
      setContact({ ok: err instanceof ApiError && err.status > 0 && err.status < 500, at: new Date() })
    }
  }

  async function nextPage() {
    if (state.kind !== 'done' || !state.page.nextCursor || !submitted.current) return
    const previous = state
    const query = { ...submitted.current, cursor: state.page.nextCursor }
    inflight.current?.abort()
    const ctrl = new AbortController()
    inflight.current = ctrl
    setState({ kind: 'loading' })
    try {
      const page = await fetchLogs(query, ctrl.signal)
      if (ctrl.signal.aborted) return
      setState({ ...previous, page })
      setContact({ ok: true, at: new Date() })
    } catch (err) {
      if (ctrl.signal.aborted) return
      setState({ kind: 'error', message: err instanceof Error ? err.message : '다음 결과를 불러오지 못했습니다.' })
      setContact({ ok: err instanceof ApiError && err.status > 0 && err.status < 500, at: new Date() })
    }
  }

  /** 분류 조건을 바꾸고, 이미 조회한 적이 있으면 바로 다시 조회한다(오류 모아보기의 '경고 포함') */
  function changeFilters(next: LogFilters) {
    setFilters(next)
    if (state.kind !== 'idle') void search(undefined, undefined, undefined, next)
  }

  /** 보기(숨김 · 모두 · 숨긴 것만)를 바꾼다. 이미 조회한 적이 있으면 지금 폼 조건으로 바로 다시 조회한다. */
  function changeNoise(next: NoiseFilter) {
    setNoise(next)
    if (state.kind !== 'idle') void search(undefined, undefined, next)
  }

  function setLastHour() {
    const r = lastHour()
    setFrom(r.from)
    setTo(r.to)
  }

  /** 다른 화면(시뮬레이터 · 전체 관제)에서 장비 · UTC ISO 구간을 넘겨받아 폼을 채우고 바로 조회한다. */
  function searchRange(deviceIdValue: string, fromIso: string, toIso: string) {
    const q = { deviceId: deviceIdValue, from: toLocalInput(new Date(fromIso)), to: toLocalInput(new Date(toIso)) }
    setDeviceId(q.deviceId)
    setFrom(q.from)
    setTo(q.to)
    void search(undefined, q)
  }

  return {
    deviceId,
    setDeviceId,
    devices: devices.state,
    loadDevices: devices.load,
    from,
    setFrom,
    to,
    setTo,
    limit,
    setLimit,
    text,
    setText,
    storage,
    setStorage,
    noise,
    changeNoise,
    filters,
    setFilters,
    changeFilters,
    state,
    contact,
    search,
    nextPage,
    setLastHour,
    searchRange,
  }
}

export type LogSearch = ReturnType<typeof useLogSearch>
