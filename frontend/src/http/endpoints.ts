// DSH-530 화면이 실제로 부르는 API 목록(엔드포인트 하나에 정의 하나). 메서드 · 경로 · 쿼리/본문 타입 · 응답 타입 · 응답 검사기를 한곳에 둔다.
// 타입은 손으로 쓴다(OpenAPI 코드 생성 · zod 없음 — 결정 "A"). 응답 검사기가 있는 것은 그 결과 타입을, 없는 것은 선언한 타입을 그대로 믿는다.
// 실시간 위치(SSE · Snapshot · /__dev/*)는 map/position/*의 자기 전송 계층이 부르므로 여기 없다.
// 런타임 import는 확장자를 붙인다(Node 검사 스크립트가 api.ts · mapApi.ts를 거쳐 이 파일을 부른다).
// logStats.ts와 서로 import한다(검사기 parseStats ↔ fetchStats). 둘 다 최상위에서 상대 값을 쓰지 않아(검사기는 함수 안에서 부름) 순서와 무관하다.
import { request, type HttpMethod, type Query } from './client.ts'
import type { DevicePartsResponse, DevicesResponse, DevicesSummary } from './types/devices.ts'
import type {
  ContextView, DecodedLogDetail, LogContextQuery, LogDetailQuery, LogSearchRequestDto, LogSearchResponseDto, LogStatsRequestDto,
  LogSummary, LogSummaryQuery,
} from './types/logs.ts'
import type { RailMap } from './types/map.ts'
import type { CurrentRunResponse, RunParams, RunsResponse, SimHealth, SimRun, StopRunResponse } from './types/sim.ts'
import { parseRailMap } from '../map/validate.ts'
import { parseMap3d, type Map3d } from '../map/tour/map3d.ts'
import { parseStats, type LogStats } from '../pages/logExplorer/logStats.ts'
import { parseContext } from '../pages/logFilters.ts'
import { parseLogDetail, parseLogSearchResponse } from '../types/log-validation.ts'

export interface Endpoint<Req, Res> {
  readonly method: HttpMethod
  /** 경로. 경로 변수가 있으면 요청 값에서 만든다 */
  readonly path: string | ((req: Req) => string)
  readonly query?: (req: Req) => Query
  readonly body?: (req: Req) => unknown
  /** 응답 검사 · 변환(없으면 응답 JSON을 Res로 믿는다) */
  readonly validate?: (value: unknown) => Res
  readonly timeoutMs?: number
  readonly retry?: boolean
  readonly dedupe?: boolean
  readonly cache?: RequestCache
}

/** 정의만 한다(Req · Res 타입을 붙이는 용도). 호출은 callEndpoint */
function endpoint<Req, Res>(def: Endpoint<Req, Res>): Endpoint<Req, Res> {
  return def
}

/** 엔드포인트 하나를 부른다. 오류는 http/client의 ApiError(검사기 오류는 그대로) */
export function callEndpoint<Req, Res>(ep: Endpoint<Req, Res>, req: Req, signal?: AbortSignal): Promise<Res> {
  return request<Res>({
    method: ep.method,
    path: typeof ep.path === 'function' ? ep.path(req) : ep.path,
    query: ep.query?.(req),
    body: ep.body?.(req),
    signal,
    timeoutMs: ep.timeoutMs,
    validate: ep.validate,
    retry: ep.retry,
    dedupe: ep.dedupe,
    cache: ep.cache,
  })
}

/**
 * 로그 조회(검색 · 집계 · 상세 · 앞뒤 · 요약) 시간 제한. 큰 구간 검색은 페이지당 수십~백수십 초가 걸릴 수 있고(현황 2026-11-10),
 * 서버(OHT_STORE_CLICKHOUSE_QUERY_TIMEOUT) · 프록시(OHT_*_PROXY_READ_TIMEOUT)가 먼저 끊는 것이 원칙이라 화면 쪽은 그보다 넉넉히 둔다.
 */
export const LOG_QUERY_TIMEOUT_MS = 180_000

// ---------------------------------------------------------------- 로그 조회(OPS-809 · DSH-503 · DSH-525)

/** POST /api/v1/logs/search — 정상 저장 로그 검색(커서 페이지) */
export const searchLogsEndpoint = endpoint<LogSearchRequestDto, LogSearchResponseDto>({
  method: 'POST', path: '/api/v1/logs/search', body: (req) => req, validate: parseLogSearchResponse, timeoutMs: LOG_QUERY_TIMEOUT_MS,
})

/** POST /api/v1/logs/failures/search — 적재 실패 로그 검색 */
export const searchFailedLogsEndpoint = endpoint<LogSearchRequestDto, LogSearchResponseDto>({
  method: 'POST', path: '/api/v1/logs/failures/search', body: (req) => req, validate: parseLogSearchResponse, timeoutMs: LOG_QUERY_TIMEOUT_MS,
})

/** GET /api/v1/logs/detail — 한 줄 상세(data · raw 복원) */
export const logDetailEndpoint = endpoint<LogDetailQuery, DecodedLogDetail>({
  method: 'GET', path: '/api/v1/logs/detail',
  query: (q) => ({ device_id: q.device_id, source: q.source, offset: q.offset, storage_status: q.storage_status }),
  validate: parseLogDetail, timeoutMs: LOG_QUERY_TIMEOUT_MS,
})

/** GET /api/v1/logs/context — 같은 장비 앞뒤 로그(DSH-503) */
export const logContextEndpoint = endpoint<LogContextQuery, ContextView>({
  method: 'GET', path: '/api/v1/logs/context',
  query: (q) => ({ deviceId: q.deviceId, source: q.source, offset: q.offset, before: q.before, after: q.after }),
  validate: parseContext, timeoutMs: LOG_QUERY_TIMEOUT_MS,
})

/** GET /api/v1/logs/summary — 기간 요약(24시간 이하) */
export const logSummaryEndpoint = endpoint<LogSummaryQuery, LogSummary>({
  method: 'GET', path: '/api/v1/logs/summary',
  query: (q) => ({ from: q.from, to: q.to, deviceId: q.deviceId }),
  timeoutMs: LOG_QUERY_TIMEOUT_MS,
})

/** POST /api/v1/logs/search/stats — 정상 저장 로그 정확 집계(DSH-525) */
export const logStatsEndpoint = endpoint<LogStatsRequestDto, LogStats>({
  method: 'POST', path: '/api/v1/logs/search/stats', body: (req) => req, validate: (v) => parseStats(v, 'stored'), timeoutMs: LOG_QUERY_TIMEOUT_MS,
})

/** POST /api/v1/logs/failures/search/stats — 적재 실패 로그 정확 집계(DSH-525) */
export const failedLogStatsEndpoint = endpoint<LogStatsRequestDto, LogStats>({
  method: 'POST', path: '/api/v1/logs/failures/search/stats', body: (req) => req, validate: (v) => parseStats(v, 'failed'), timeoutMs: LOG_QUERY_TIMEOUT_MS,
})

// ---------------------------------------------------------------- 장비 상태(DSH-505 · DSH-527)

/** GET /api/v1/devices — 장비 목록 · 상태(전체 한 번에) */
export const devicesEndpoint = endpoint<void, DevicesResponse>({ method: 'GET', path: '/api/v1/devices' })

/** GET /api/v1/devices/summary — 장비 상태 건수 */
export const devicesSummaryEndpoint = endpoint<void, DevicesSummary>({ method: 'GET', path: '/api/v1/devices/summary' })

/** GET /api/v1/devices/{id}/parts — 기기 한 대의 부품 상태 */
export const devicePartsEndpoint = endpoint<{ deviceId: string }, DevicePartsResponse>({
  method: 'GET', path: (req) => `/api/v1/devices/${encodeURIComponent(req.deviceId)}/parts`,
})

// ---------------------------------------------------------------- 레일 맵(DSH-514)

/**
 * GET /api/v1/map(맵 식별자 · 조건이 생기면 쿼리까지 넣은 path). 대외비라 브라우저 캐시에 남기지 않는다(no-store).
 * 나눠 쓰기 · 무효화는 map/mapApi.ts가 직접 하므로 여기서는 끈다(무효화 뒤 새 요청이 옛 요청에 붙지 않게).
 * 맵 설정 오류(MAP_UNAVAILABLE 503 등)는 다시 보내도 같아 재시도도 끈다 — 다음 진입이 다시 요청한다.
 */
export const railMapEndpoint = endpoint<{ path: string }, RailMap>({
  method: 'GET', path: (req) => req.path, validate: parseRailMap, cache: 'no-store', dedupe: false, retry: false, timeoutMs: 60_000,
})

/**
 * GET /api/v1/map3d(DSH-531 3D 견학 모드 — 레일 맵에 높이 · 곡선 점 · 장비 높이를 붙인 파일). 레일 맵과 같이 대외비라 no-store,
 * 설정 오류(MAP3D_NOT_CONFIGURED 404 · MAP3D_STALE 409 · MAP3D_INVALID 503)는 다시 보내도 같아 재시도하지 않는다.
 */
export const map3dEndpoint = endpoint<void, Map3d>({
  method: 'GET', path: '/api/v1/map3d', validate: parseMap3d, cache: 'no-store', dedupe: false, retry: false, timeoutMs: 60_000,
})

// ---------------------------------------------------------------- QA-911 시뮬레이터 실행기(/sim, 개발 서버 전용)
// 실행기가 꺼져 있으면 바로 '연결 못 함'을 보여야 해서 다시 보내지 않는다.

export const simHealthEndpoint = endpoint<void, SimHealth>({ method: 'GET', path: '/sim/v1/health', retry: false })
export const simCurrentRunEndpoint = endpoint<void, CurrentRunResponse>({ method: 'GET', path: '/sim/v1/runs/current', retry: false })
export const simRunsEndpoint = endpoint<void, RunsResponse>({ method: 'GET', path: '/sim/v1/runs', retry: false })
export const simStartRunEndpoint = endpoint<RunParams, SimRun>({ method: 'POST', path: '/sim/v1/runs', body: (req) => req })
export const simStopRunEndpoint = endpoint<void, StopRunResponse>({ method: 'POST', path: '/sim/v1/runs/current/stop' })
