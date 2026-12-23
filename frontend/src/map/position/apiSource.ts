// DSH-514 4단계: 저장된 로그(ClickHouse)를 기존 조회 API `POST /api/v1/logs/search/legacy`(DSH-511 계약)로 받아 위치 이벤트로 바꾼다.
// 새 백엔드 API 없이 쓴다. 응답은 최신순 · 커서 방식이라, 요청 범위를 끝까지 받은 뒤 시각순으로 정렬해 넘긴다.
// 위치 계산은 개발용 로더와 같은 정규화(normalize) → 타임라인 → 위치 계산을 그대로 쓴다.
// STO-403 뒤 `/search`는 snake_case 계약이고 행에 data가 없다 — 위치 계산에 data가 필요해 camelCase · dataJson을 그대로 주는 legacy 경로를 쓴다.
import { logLogger } from '../../schema/names.ts'
import { normalizeRecord, sortAndDedupe, toEvent, type PositionEvent, type RawRecord } from './normalize.ts'
import { emitInBatches, emptyStats, type PositionSource, type SourceProgress, type SourceResult, type SourceStats } from './sources.ts'

export const SEARCH_PATH = '/api/v1/logs/search/legacy'

/** 조회 API 응답 한 행(StoredLog 중 여기서 쓰는 필드) */
export interface StoredLogItem {
  deviceId: string
  source: string
  offset: number
  logType: string
  eventTime: string
  eventGroup: string
  eventName: string
  dataJson: Record<string, unknown> | null
}

interface SearchBody {
  from: string
  to: string
  deviceIds: string[]
  logTypes: string[]
  dataConditions?: { path: string; op: 'eq'; value: string }[]
  limit: number
  cursor?: string
}

/**
 * 위치 계산에 필요한 로그만 받는 조회 묶음.
 * - SIDEA: 상태 송신 · 통과 · 도착 · 노드 찾기 · 주행 명령 · 경로가 모두 여기 있다. 이벤트 이름으로는 서버에서 거를 수 없어 전부 받는다.
 * - MAIN_A 일시정지: 일시정지는 data.phase가 start · end인 이벤트다. MAIN_A의 나머지(주행 상태 등, 위치 계산에 안 씀)를 빼려고
 *   같은 data 조건으로 서버에서 거른다(phase가 있는 다른 이벤트도 함께 오지만 정규화가 버린다).
 * - SIDEB 파일의 주행 명령은 SIDEA 기록과 같은 명령의 중복이라 받지 않는다(두 출처 비교에서 결과 차이 0 확인, result §10).
 */
export const POSITION_QUERIES: { step: string; logTypes: string[]; dataConditions?: SearchBody['dataConditions'] }[] = [
  { step: 'SIDEA', logTypes: ['SIDEA'] },
  { step: 'MAIN_A 일시정지 시작', logTypes: ['MAIN_A'], dataConditions: [{ path: 'phase', op: 'eq', value: 'start' }] },
  { step: 'MAIN_A 일시정지 끝', logTypes: ['MAIN_A'], dataConditions: [{ path: 'phase', op: 'eq', value: 'end' }] },
]

export interface StoredQuery {
  deviceIds: string[]
  /** UTC ms, [from, to) */
  from: number
  to: number
}

export interface StoredLimits {
  /** 한 번 불러오기의 요청 수 상한 */
  maxRequests: number
  /** 한 번 불러오기의 받은 행 상한 */
  maxRows: number
  /** 페이지 크기(API 최대 500) */
  pageSize: number
}

/**
 * 차량 수 · 구간 · 예상 행 상한과, 받는 중의 요청 · 행 상한.
 * 예상치 안에서만 시작하고, 추정이 빗나가 상한을 넘으면 멈춘다(부분 결과는 재생하지 않음).
 */
export const STORED_LIMITS = {
  maxDevices: 10,
  maxRangeMs: 60 * 60_000,
  defaultRangeMs: 10 * 60_000,
  maxEstimatedRows: 60_000,
  request: { maxRequests: 200, maxRows: 90_000, pageSize: 500 } satisfies StoredLimits,
}

/** 차량 1대 · 1분 SIDEA 로그 행 — 시작 전 범위 안내용 추정 */
export const EST_SIDEA_ROWS_PER_VEHICLE_MINUTE = 500

const DEVICE_ID = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/

export type QueryCheck = { ok: true; query: StoredQuery; estimatedRows: number } | { ok: false; reason: string; estimatedRows?: number }

/** 입력을 확인하고 예상 행 수를 낸다. 상한을 넘으면 이유와 예상치를 돌려준다. */
export function checkStoredQuery(deviceText: string, from: number, to: number, limits = STORED_LIMITS): QueryCheck {
  const deviceIds = [...new Set(deviceText.split(/[\s,]+/).map((s) => s.trim()).filter(Boolean))]
  if (deviceIds.length === 0) return { ok: false, reason: '차량 ID를 하나 이상 입력하세요(쉼표로 구분).' }
  const bad = deviceIds.find((d) => !DEVICE_ID.test(d))
  if (bad) return { ok: false, reason: `차량 ID 형식이 맞지 않습니다: ${bad.slice(0, 40)}` }
  if (!Number.isFinite(from) || !Number.isFinite(to)) return { ok: false, reason: '조회 시작 · 종료 시각을 입력하세요.' }
  if (from >= to) return { ok: false, reason: '종료 시각은 시작 시각보다 뒤여야 합니다.' }
  const minutes = (to - from) / 60_000
  const estimatedRows = Math.round(deviceIds.length * minutes * EST_SIDEA_ROWS_PER_VEHICLE_MINUTE)
  const estimate = `예상 약 ${estimatedRows.toLocaleString()}행 · 요청 약 ${Math.ceil(estimatedRows / limits.request.pageSize).toLocaleString()}회`
  if (deviceIds.length > limits.maxDevices) {
    return { ok: false, estimatedRows, reason: `차량은 한 번에 ${limits.maxDevices}대까지입니다(${deviceIds.length}대 입력, ${estimate}). 브라우저로 원본 로그를 모두 받아 계산하므로 차량을 나눠 조회하세요.` }
  }
  if (to - from > limits.maxRangeMs) {
    return { ok: false, estimatedRows, reason: `구간은 한 번에 ${limits.maxRangeMs / 60_000}분까지입니다(${Math.round(minutes)}분 입력, ${estimate}). 구간을 나눠 조회하세요.` }
  }
  if (estimatedRows > limits.maxEstimatedRows) {
    return { ok: false, estimatedRows, reason: `${estimate}로 한 번에 받을 수 있는 ${limits.maxEstimatedRows.toLocaleString()}행을 넘습니다(10대 × 10분이 약 9초 · 50MB). 차량 수나 구간을 줄이세요.` }
  }
  return { ok: true, query: { deviceIds, from, to }, estimatedRows }
}

/** 조회 API 응답이 계약과 다를 때(요청하지 않은 차량 · 구간 밖 시각 · 필수 필드 없음). 우회하지 않고 실패로 끝낸다. */
export class StoredContractError extends Error {}

const RETRY_503 = 2
const RETRY_DELAY_MS = 300
const utf8 = new TextEncoder()
const utf8Bytes = (s: string) => utf8.encode(s).length
/** 취소되면 바로 깨어나는 대기 */
const sleep = (ms: number, signal: AbortSignal) =>
  new Promise<void>((resolve, reject) => {
    const t = setTimeout(resolve, ms)
    signal.addEventListener('abort', () => (clearTimeout(t), reject(new DOMException('aborted', 'AbortError'))), { once: true })
  })

const isObj = (v: unknown): v is Record<string, unknown> => typeof v === 'object' && v !== null && !Array.isArray(v)

/** 응답 한 행 → 정규화 입력. 계약에 맞지 않으면 StoredContractError. */
type StoredRow = RawRecord & { key: string; source: string; offset: number; t: number }

export function toRawRecord(item: unknown, q: StoredQuery): StoredRow {
  if (!isObj(item)) throw new StoredContractError('조회 API 응답 행이 객체가 아닙니다')
  const { deviceId, source, offset, logType, eventTime, eventGroup, eventName, dataJson } = item
  if (typeof deviceId !== 'string' || typeof source !== 'string' || typeof offset !== 'number' || typeof logType !== 'string' || typeof eventTime !== 'string') {
    throw new StoredContractError('조회 API 응답 행에 deviceId · source · offset · logType · eventTime이 없습니다')
  }
  if (!q.deviceIds.includes(deviceId)) throw new StoredContractError(`요청하지 않은 차량의 행이 왔습니다(${deviceId.slice(0, 40)})`)
  const t = Date.parse(eventTime)
  if (!Number.isFinite(t) || t < q.from || t >= q.to) throw new StoredContractError('요청 구간 밖 시각의 행이 왔습니다')
  if (dataJson !== null && dataJson !== undefined && !isObj(dataJson)) throw new StoredContractError('dataJson이 객체가 아닙니다')
  return {
    // 저장 고유 키는 (장비, 파일, 위치)다 — 파일 경로가 장비마다 같아도 다른 차량 행을 중복으로 버리지 않게
    key: `${deviceId}\u0000${source}\u0000${offset}`,
    source,
    offset,
    t,
    vehicleId: deviceId,
    logType,
    time: eventTime,
    grp: typeof eventGroup === 'string' ? eventGroup : '',
    ev: typeof eventName === 'string' ? eventName : '',
    data: (dataJson ?? null) as Record<string, unknown> | null,
  }
}

export interface FetchStoredOptions {
  signal: AbortSignal
  limits?: StoredLimits
  onProgress?: (p: SourceProgress) => void
  /** 테스트 · Node 비교 도구용(기본 globalThis.fetch) */
  fetch?: typeof fetch
  /** 기본은 같은 출처(''), Node 비교 도구는 http://127.0.0.1:… */
  baseUrl?: string
  /** 조회 묶음(기본 POSITION_QUERIES). 비교 도구가 SIDEB 포함 · MAIN_A 전체 같은 다른 조합을 잴 때만 바꾼다 */
  queries?: typeof POSITION_QUERIES
}

/**
 * 요청 범위를 끝까지 받아 시각순 · 중복 제거된 위치 이벤트를 만든다.
 * complete · empty가 아니면 events는 비어 있다(일부만 받은 결과를 완전한 이력처럼 쓰지 않게).
 */
export async function fetchStoredEvents(q: StoredQuery, o: FetchStoredOptions): Promise<SourceResult & { events: PositionEvent[] }> {
  const limits = o.limits ?? STORED_LIMITS.request
  const doFetch = o.fetch ?? globalThis.fetch.bind(globalThis)
  const stats: SourceStats = emptyStats()
  const t0 = performance.now()
  const rows: StoredRow[] = []
  const seenRows = new Set<string>()
  const done = (outcome: SourceResult['outcome'], message?: string, events: PositionEvent[] = []) => {
    stats.ms = Math.round(performance.now() - t0)
    return { outcome, message, stats, events }
  }
  const from = new Date(q.from).toISOString()
  const to = new Date(q.to).toISOString()
  const parts = o.queries ?? POSITION_QUERIES
  let retries = 0
  try {
    for (const part of parts) {
      const body: SearchBody = { from, to, deviceIds: q.deviceIds, logTypes: part.logTypes.map(logLogger), limit: limits.pageSize }
      if (part.dataConditions) body.dataConditions = part.dataConditions
      const cursors = new Set<string>()
      for (;;) {
        if (o.signal.aborted) return done('cancelled', '조회를 취소했습니다. 받은 일부는 쓰지 않습니다.')
        if (stats.requests >= limits.maxRequests) {
          return done('partial', `요청 ${limits.maxRequests}회 상한에 걸려 일부(${stats.rows.toLocaleString()}행)만 받았습니다. 차량 수나 구간을 줄이세요.`)
        }
        stats.requests++
        const res = await doFetch(`${o.baseUrl ?? ''}${SEARCH_PATH}`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(body),
          signal: o.signal,
          cache: 'no-store',
        })
        const text = await res.text()
        stats.bytes += utf8Bytes(text)
        // 검색 동시 실행 한도(503)는 잠깐 뒤 같은 페이지를 다시 요청한다(최대 RETRY_503회, 요청 수 상한에 포함)
        if (res.status === 503 && retries < RETRY_503) {
          retries++
          await sleep(RETRY_DELAY_MS * retries, o.signal)
          continue
        }
        retries = 0
        let page: unknown
        try {
          page = JSON.parse(text)
        } catch {
          page = null
        }
        if (!res.ok) {
          const msg = isObj(page) && typeof page.message === 'string' ? page.message : res.statusText
          return done('failed', `조회 API 오류(HTTP ${res.status}): ${String(msg).slice(0, 200)}`)
        }
        if (!isObj(page) || !Array.isArray(page.items)) throw new StoredContractError('조회 API 응답에 items가 없습니다')
        const next = page.nextCursor
        if (next !== null && next !== undefined && typeof next !== 'string') throw new StoredContractError('nextCursor 형식이 맞지 않습니다')
        let fresh = 0
        for (const item of page.items) {
          const r = toRawRecord(item, q)
          if (seenRows.has(r.key)) {
            stats.pageDuplicates++
            continue
          }
          seenRows.add(r.key)
          fresh++
          stats.rows++
          rows.push(r)
        }
        o.onProgress?.({ requests: stats.requests, rows: stats.rows, step: part.step })
        if (stats.rows > limits.maxRows && (next || part !== parts[parts.length - 1])) {
          return done('partial', `${limits.maxRows.toLocaleString()}행 상한에 걸려 일부만 받았습니다. 차량 수나 구간을 줄이세요.`)
        }
        if (!next) break
        // 같은 커서가 다시 오거나, 다음 페이지가 있다는데 새 행이 없으면 진행이 멈춘 것 — 무한 요청을 막는다
        if (cursors.has(next)) return done('failed', '조회 API가 같은 다음 페이지 커서를 다시 돌려줬습니다(무한 반복 방지로 중단).')
        if (fresh === 0) return done('failed', '조회 API가 다음 페이지가 있다고 했지만 새 행이 없습니다(진행 멈춤으로 중단).')
        cursors.add(next)
        body.cursor = next
      }
    }
  } catch (e) {
    if (o.signal.aborted) return done('cancelled', '조회를 취소했습니다. 받은 일부는 쓰지 않습니다.')
    if (e instanceof StoredContractError) return done('failed', `조회 API 응답이 계약과 다릅니다: ${e.message}`)
    return done('failed', `조회 API에 연결하지 못했습니다: ${e instanceof Error ? e.message : String(e)}`)
  }
  // 같은 밀리초에 여러 줄이 찍히는 일이 흔하다(통과 → 도착, 경로 여러 개). 그 순서는 원본 파일 안의 기록 순서이고 위치 결과에 영향을 준다.
  // 응답은 최신순이라 받은 순서를 쓰면 거꾸로 된다 → 시각 · 차량 · 파일 · 파일 안 위치(offset) 순으로 되돌려 입력 순서를 매긴다(개발 로더와 같은 기준).
  const cmp = (x: string, y: string) => (x < y ? -1 : x > y ? 1 : 0)
  rows.sort((a, b) => a.t - b.t || cmp(a.vehicleId, b.vehicleId) || cmp(a.source, b.source) || a.offset - b.offset)
  const raw: PositionEvent[] = []
  let seq = 0
  for (const r of rows) {
    const n = normalizeRecord(r)
    if (!n.ok) {
      stats.invalidEvents[n.reason] = (stats.invalidEvents[n.reason] ?? 0) + 1
      continue
    }
    if (!n.body) continue
    const e = toEvent(r, n.body, ++seq)
    if (!e) {
      stats.invalidEvents.time = (stats.invalidEvents.time ?? 0) + 1
      continue
    }
    raw.push(e)
  }
  const { events, duplicates } = sortAndDedupe(raw)
  stats.duplicates = duplicates
  stats.positionEvents = events.length
  if (events.length === 0) return done('empty', stats.rows ? '이 구간의 로그에 위치 이벤트가 없습니다.' : '이 차량 · 구간에 저장된 로그가 없습니다.')
  return done('complete', undefined, events)
}

/** 저장된 로그 출처. 끝까지 받은 뒤(complete)에만 묶음을 넘긴다. */
export function createStoredSource(q: StoredQuery, opts: Omit<FetchStoredOptions, 'signal' | 'onProgress'> = {}): PositionSource {
  const fmt = (t: number) => new Date(t).toISOString().slice(0, 19).replace('T', ' ')
  return {
    kind: 'stored',
    label: `${q.deviceIds.length}대 · ${fmt(q.from)} ~ ${fmt(q.to)} UTC`,
    async stream(signal, onBatch, onProgress) {
      const r = await fetchStoredEvents(q, { ...opts, signal, onProgress })
      if (r.outcome !== 'complete') return { outcome: r.outcome, message: r.message, stats: r.stats }
      try {
        if (!(await emitInBatches(r.events, signal, onBatch))) return { outcome: 'cancelled', message: '조회를 취소했습니다.', stats: r.stats }
      } catch (e) {
        if (signal.aborted) return { outcome: 'cancelled', message: '조회를 취소했습니다.', stats: r.stats }
        return { outcome: 'failed', message: `받은 로그로 계산하지 못했습니다: ${e instanceof Error ? e.message : String(e)}`, stats: r.stats }
      }
      return { outcome: 'complete', stats: r.stats }
    },
  }
}
