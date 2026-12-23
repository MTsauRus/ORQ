import { useEffect, useRef, useState } from 'react'
import { ApiError, searchLogs, toStoredLog, type StoredLog } from '../../api.ts'
import type { SearchCursor } from '../../types/log-row.ts'
import { useDeviceIds } from '../../devices/useDeviceIds.ts'
import type { ApiContact } from '../useLogSearch.ts'
import {
  EMPTY_DRAFT, appendRows, buildSearchRequest, resolveRange, toLocalInput, validateDraft,
  type AppliedSearch, type FilterChip, type SearchDraft,
} from './logQuery.ts'
import { fetchStats, statsError, statsMode, type StatsState } from './logStats.ts'

// DSH-526 로그 조회 화면 상태. 편집 중 조건(draft)과 적용한 조건(applied)을 나눈다 — 검색을 눌러야 결과가 바뀐다.
// 목록: 기존 검색 API(cursor 100건씩, 서버 정렬 · 중복 제거 그대로). 더 보기는 뒤에 붙이고, 실패하면 이미 받은 줄을 지키고 다시 시도한다.
// 집계: DSH-525 API(아직 없음). 기본은 부르지 않는다(logStats.ts). 목록과 따로 요청하고 따로 실패한다.
// App.tsx 연결용으로 기존 useLogSearch와 같은 contact · searchRange를 낸다.

export type ListState =
  | { kind: 'idle' }
  | { kind: 'loading' }
  | { kind: 'error'; message: string }
  | {
      kind: 'ready'
      rows: StoredLog[]
      nextCursor: SearchCursor | null
      /** 더 보기 상태 */
      more: { kind: 'idle' } | { kind: 'loading' } | { kind: 'error'; message: string }
      /** 받은 페이지 수(첫 페이지 포함) */
      pages: number
      /** 페이지 경계에서 이미 받은 줄이 다시 와서 뺀 수(보통 0) */
      duplicates: number
    }

export type ViewMode = 'device' | 'time'

const STATS_MODE = statsMode(import.meta.env.VITE_LOG_STATS as string | undefined, import.meta.env.DEV)

function errorText(err: unknown): string {
  if (err instanceof ApiError) return `${err.status} ${err.code}: ${err.message}`
  return err instanceof Error ? err.message : '서버에 연결하지 못했습니다. 수집 서버가 실행 중인지 확인하세요.'
}

export function useLogExplorer() {
  const [draft, setDraft] = useState<SearchDraft>(EMPTY_DRAFT)
  const [applied, setApplied] = useState<AppliedSearch | null>(null)
  const [invalid, setInvalid] = useState<string[]>([])
  const [list, setList] = useState<ListState>({ kind: 'idle' })
  const [stats, setStats] = useState<StatsState>(STATS_MODE === 'off' ? { kind: 'unavailable' } : { kind: 'idle' })
  const [view, setView] = useState<ViewMode>('device')
  const [contact, setContact] = useState<ApiContact | null>(null)
  const devices = useDeviceIds()
  /** 개발용 Mock이 비동기로 읽는 최신 장비 목록 */
  const knownIds = useRef<readonly string[]>([])
  useEffect(() => {
    knownIds.current = devices.state.kind === 'done' ? devices.state.ids : []
  }, [devices.state])
  const listCtrl = useRef<AbortController | null>(null)
  const statsCtrl = useRef<AbortController | null>(null)
  /** 적용 차수. 늦게 온 이전 조건의 응답을 버린다 */
  const gen = useRef(0)
  useEffect(() => () => { listCtrl.current?.abort(); statsCtrl.current?.abort() }, [])

  function update(patch: Partial<SearchDraft>) {
    setDraft((d) => ({ ...d, ...patch }))
  }

  function runStats(a: AppliedSearch, g: number) {
    statsCtrl.current?.abort()
    if (STATS_MODE === 'off') { setStats({ kind: 'unavailable' }); return }
    const request = buildSearchRequest(a)
    if (import.meta.env.DEV && STATS_MODE === 'mock') {
      // 개발 서버 전용: 운영 빌드에서는 이 분기와 Mock 모듈이 통째로 빠진다
      setStats({ kind: 'loading' })
      void import('./logStatsMock.ts').then((m) => { if (gen.current === g) setStats({ kind: 'done', stats: m.mockStats(request, a.draft.track, knownIds.current) }) })
      return
    }
    const ctrl = new AbortController()
    statsCtrl.current = ctrl
    setStats({ kind: 'loading' })
    fetchStats(request, a.draft.track, ctrl.signal)
      .then((s) => { if (gen.current === g && !ctrl.signal.aborted) setStats({ kind: 'done', stats: s }) })
      .catch((err: unknown) => { if (gen.current === g && !ctrl.signal.aborted) setStats(statsError(err)) })
  }

  async function runList(a: AppliedSearch, g: number) {
    listCtrl.current?.abort()
    const ctrl = new AbortController()
    listCtrl.current = ctrl
    setList({ kind: 'loading' })
    try {
      const res = await searchLogs(buildSearchRequest(a), ctrl.signal, a.draft.track)
      if (gen.current !== g || ctrl.signal.aborted) return
      const first = appendRows([], res.rows.map(toStoredLog))
      setList({ kind: 'ready', rows: first.rows, nextCursor: res.next_cursor, more: { kind: 'idle' }, pages: 1, duplicates: first.duplicates })
      setContact({ ok: true, at: new Date() })
    } catch (err) {
      if (gen.current !== g || ctrl.signal.aborted) return
      setList({ kind: 'error', message: errorText(err) })
      setContact({ ok: err instanceof ApiError && err.status > 0 && err.status < 500, at: new Date() })
    }
  }

  /** 조건을 적용하고 처음부터 조회한다(cursor 초기화). 검증에 걸리면 조회하지 않는다 */
  function apply(next: SearchDraft = draft): boolean {
    const now = Date.now()
    const problems = validateDraft(next, now)
    setInvalid(problems)
    if (problems.length) return false
    const range = resolveRange(next, now)
    if (!range) return false
    const a: AppliedSearch = { draft: next, ...range }
    const g = ++gen.current
    if (STATS_MODE === 'mock') devices.load() // 개발용 Mock이 알고 있는 장비로 나누도록
    setDraft(next)
    setApplied(a)
    void runList(a, g)
    runStats(a, g)
    return true
  }

  /** 적용한 조건으로 다시(목록 실패 뒤 · 기간 갱신 없이) */
  function retry() {
    if (!applied) return
    const g = ++gen.current
    void runList(applied, g)
    runStats(applied, g)
  }

  function retryStats() {
    if (applied) runStats(applied, gen.current)
  }

  /** 다음 100건. 실패해도 이미 받은 줄은 그대로 */
  async function loadMore() {
    if (list.kind !== 'ready' || !list.nextCursor || list.more.kind === 'loading' || !applied) return
    const g = gen.current
    const cursor = list.nextCursor
    listCtrl.current?.abort()
    const ctrl = new AbortController()
    listCtrl.current = ctrl
    setList({ ...list, more: { kind: 'loading' } })
    try {
      const res = await searchLogs(buildSearchRequest(applied, cursor), ctrl.signal, applied.draft.track)
      if (gen.current !== g || ctrl.signal.aborted) return
      setList((cur) => {
        if (cur.kind !== 'ready') return cur
        const merged = appendRows(cur.rows, res.rows.map(toStoredLog))
        return { ...cur, rows: merged.rows, nextCursor: res.next_cursor, more: { kind: 'idle' }, pages: cur.pages + 1, duplicates: cur.duplicates + merged.duplicates }
      })
      setContact({ ok: true, at: new Date() })
    } catch (err) {
      if (gen.current !== g || ctrl.signal.aborted) return
      setList((cur) => (cur.kind === 'ready' ? { ...cur, more: { kind: 'error', message: errorText(err) } } : cur))
      setContact({ ok: err instanceof ApiError && err.status > 0 && err.status < 500, at: new Date() })
    }
  }

  /** 칩 하나를 빼고 바로 다시 조회 */
  function removeChip(chip: FilterChip) {
    if (chip.without) apply(chip.without)
  }

  /** 편집 중 조건만 기본값으로(적용한 결과는 그대로, 검색을 눌러야 바뀜) */
  function resetDraft() {
    setDraft(EMPTY_DRAFT)
    setInvalid([])
  }

  /** 다른 화면(전체 관제 기기 로그 · 시뮬레이터)에서 장비 · UTC 구간을 받아 바로 조회. 기존 useLogSearch와 같은 모양 */
  function searchRange(deviceId: string, fromIso: string, toIso: string) {
    apply({
      ...EMPTY_DRAFT, preset: 'custom',
      customFrom: toLocalInput(new Date(fromIso)), customTo: toLocalInput(new Date(toIso)),
      devices: deviceId.trim() ? [deviceId.trim()] : [],
    })
  }

  /** 장비별 보기에서 '이 장비만' */
  function onlyDevice(deviceId: string) {
    if (applied) apply({ ...applied.draft, devices: [deviceId] })
  }

  return {
    draft, update, setDraft, applied, invalid, list, stats, statsMode: STATS_MODE, view, setView, contact,
    devices: devices.state, loadDevices: devices.load,
    apply, retry, retryStats, loadMore, removeChip, resetDraft, searchRange, onlyDevice,
  }
}

export type LogExplorer = ReturnType<typeof useLogExplorer>
