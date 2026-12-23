// OPS-809 조회 API 클라이언트. 같은 출처의 /api 로 부른다(개발: Vite proxy, compose: nginx proxy).
// DSH-530: 요청은 공통 요청 계층(http/client.ts)과 엔드포인트 정의(http/endpoints.ts)를 거친다. 함수 이름 · 시그니처는 그대로다.
// API 응답 모양은 http/types/로 옮겼고, 기존 import가 그대로 되게 여기서 다시 내보낸다.

import type { DecodedLogDetail, LogSearchRequestDto, LogSearchResponseDto, LogSummaryRow, NoiseClass, NoiseFilter } from './types/log-contract.ts'
import type { SearchCursor } from './types/log-row.ts'
import type { DevicesResponse, DevicesSummary } from './devices/deviceList.ts'
import type { DevicePartsResponse } from './devices/partStatus.ts'
import type { LogSummary } from './http/types/logs.ts'
import {
  callEndpoint, devicePartsEndpoint, devicesEndpoint, devicesSummaryEndpoint, logContextEndpoint, logDetailEndpoint, logSummaryEndpoint,
  searchFailedLogsEndpoint, searchLogsEndpoint,
} from './http/endpoints.ts'
import { EMPTY_FILTERS, filterRequest, type ContextItem, type ContextView, type LogFilters } from './pages/logFilters.ts'
export type { JsonValue, NoiseClass, NoiseFilter } from './types/log-contract.ts'
export type { LogSummary } from './http/types/logs.ts'
export { ApiError, type ApiErrorKind } from './http/client.ts'

export interface StoredLog {
  deviceId: string
  source: string
  offset: number
  logFamily: string
  logType: string
  /** UTC ISO 8601. INVALID 행은 collected_at으로 대체된 값(eventTimeSource로 구분) */
  eventTime: string
  eventTimeSource: 'raw' | 'collected_at'
  level: string
  eventGroup: string
  eventName: string
  parseStatus: 'VALID' | 'INVALID'
  parseError: string
  collectedAt: string
  /** 수집 서버가 받은 시각(DSH-507). 응답에 없으면 null */
  receivedAt: string | null
  storedAt: string
  searchText: string
  noiseClass: NoiseClass
  /** Original snake_case API row. Camel fields above only adapt the existing UI. */
  canonical: LogSummaryRow
}

export interface LogPage {
  deviceId: string | null
  from: string
  to: string
  limit: number
  noise: NoiseFilter
  count: number
  items: StoredLog[]
  text: string
  nextCursor: SearchCursor | null
  storage: 'stored' | 'failed'
  /** 이 결과에 적용한 분류 조건(DSH-503) */
  filters: LogFilters
}

export interface LogQuery {
  deviceId: string
  /** UTC ISO 8601 (Z) */
  from: string
  to: string
  limit: number
  /** 목록에만 쓴다. 없으면 서버 기본(include) */
  noise?: NoiseFilter
  text?: string
  cursor?: SearchCursor
  storage?: 'stored' | 'failed'
  /** DSH-503 분류 조건(서버에서 거름). 없으면 전체 */
  filters?: LogFilters
}

export async function searchLogs(request: LogSearchRequestDto, signal: AbortSignal, storage: 'stored' | 'failed' = 'stored'): Promise<LogSearchResponseDto> {
  return callEndpoint(storage === 'failed' ? searchFailedLogsEndpoint : searchLogsEndpoint, request, signal)
}

export function toStoredLog(row: LogSummaryRow): StoredLog {
  return {
    deviceId: row.device_id, source: row.source, offset: row.offset,
    logFamily: row.log_family, logType: row.log_type,
    eventTime: row.event_time, eventTimeSource: row.event_time_source,
    level: row.level, eventGroup: row.grp,
    eventName: row.type.startsWith(`${row.grp}/`) ? row.type.slice(row.grp.length + 1) : row.type,
    parseStatus: row.parse_status, parseError: row.parse_error,
    collectedAt: row.collected_at, receivedAt: row.received_at ?? null, storedAt: row.stored_at,
    searchText: row.search_text, noiseClass: row.noise_class, canonical: row,
  }
}

export async function fetchLogs(q: LogQuery, signal: AbortSignal): Promise<LogPage> {
  const request: LogSearchRequestDto = {
    from: q.from, to: q.to, limit: q.limit,
    ...(q.deviceId.trim() ? { device_ids: [q.deviceId.trim()] } : {}),
    ...(q.text?.trim() ? { text: q.text.trim() } : {}),
    ...(q.noise ? { noise: q.noise } : {}),
    ...(q.cursor ? { cursor: q.cursor } : {}),
    ...(q.filters ? filterRequest(q.filters) : {}),
  }
  const result = await searchLogs(request, signal, q.storage)
  return {
    deviceId: q.deviceId.trim() || null, from: q.from, to: q.to, limit: q.limit,
    noise: q.noise ?? 'include', text: q.text?.trim() ?? '', count: result.rows.length,
    items: result.rows.map(toStoredLog), nextCursor: result.next_cursor,
    storage: q.storage ?? 'stored', filters: q.filters ?? EMPTY_FILTERS,
  }
}

export async function fetchLogDetail(row: StoredLog, signal: AbortSignal): Promise<DecodedLogDetail> {
  return callEndpoint(logDetailEndpoint, {
    device_id: row.deviceId, source: row.source, offset: row.offset,
    storage_status: row.canonical.storage_status,
  }, signal)
}

/**
 * DSH-503 장비 통합 타임라인: 고른 줄(정상 저장) 기준 같은 장비의 앞 · 뒤 로그(모든 종류, 시간순).
 * 조회 조건 · 숨김 보기와 무관하다. 기준 시각 ±24시간 안에서 찾고, more*가 true면 끝 줄로 다시 부르면 이어진다.
 */
export async function fetchContext(
  anchor: Pick<ContextItem, 'deviceId' | 'source' | 'offset'>,
  size: { before: number; after: number },
  signal: AbortSignal,
): Promise<ContextView> {
  return callEndpoint(logContextEndpoint, {
    deviceId: anchor.deviceId, source: anchor.source, offset: anchor.offset,
    before: size.before, after: size.after,
  }, signal)
}

export function fetchSummary(q: LogQuery, signal: AbortSignal): Promise<LogSummary> {
  return callEndpoint(logSummaryEndpoint, { from: q.from, to: q.to, deviceId: q.deviceId.trim() || undefined }, signal)
}

/** DSH-505 장비 목록 · 상태(전체 한 번에 — 페이지 · 검색 · 정렬은 화면에서) */
export function fetchDevices(signal: AbortSignal): Promise<DevicesResponse> {
  return callEndpoint(devicesEndpoint, undefined, signal)
}

/** DSH-505 장비 상태 건수(상단 현황) */
export function fetchDeviceSummary(signal: AbortSignal): Promise<DevicesSummary> {
  return callEndpoint(devicesSummaryEndpoint, undefined, signal)
}

/** DSH-527 기기 한 대의 부품 상태 6개(알람 기준) */
export function fetchDeviceParts(deviceId: string, signal: AbortSignal): Promise<DevicePartsResponse> {
  return callEndpoint(devicePartsEndpoint, { deviceId }, signal)
}
