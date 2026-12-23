// DSH-526 ↔ DSH-525 정확 집계 API 연결 계층. 계약은 docs/api-spec.html §3.1 · openapi.yaml(statsLogs · statsFailedLogs).
// 집계 숫자는 로그 추이 화면(TrendPage, DSH-527)이 fetchStats로 직접 부른다. 로그 조회 화면(DSH-527 뒤 목록만)은 집계를 그리지 않으므로
// 아래 VITE_LOG_STATS는 로그 조회 화면 훅(useLogExplorer)의 호출 여부만 정한다 — 기본은 부르지 않는다(보이지 않는 집계로 DB를 쓰지 않게).
//   VITE_LOG_STATS 미설정 · off : 로그 조회 화면에서 부르지 않음
//   VITE_LOG_STATS=on   : 로그 조회 화면에서도 실제 POST /api/v1/logs/search/stats · /failures/search/stats 호출
//   VITE_LOG_STATS=mock : 개발 서버(import.meta.env.DEV)에서만 지어낸 미리보기 수치. 운영 빌드에서는 off로 본다.
// 근사값을 정확한 값처럼 보여 주지 않는다: 실패 · 준비 중이면 숫자를 그리지 않는다.

import { callEndpoint, failedLogStatsEndpoint, logStatsEndpoint } from '../../http/endpoints.ts'
import { ApiError } from '../../http/client.ts'
import type { LogStatsRequestDto } from '../../http/types/logs.ts'
import type { LogSearchRequestDto } from '../../types/log-contract.ts'
import type { Track } from './logQuery.ts'

export type StatsMode = 'off' | 'on' | 'mock'

/** env 값 → 동작. 기본 off, mock은 개발 서버에서만 */
export function statsMode(env: string | undefined, dev: boolean): StatsMode {
  if (env === 'on') return 'on'
  if (env === 'mock' && dev) return 'mock'
  return 'off'
}

export interface StatsBucket {
  start: string
  end: string
  total: number
  /** 정상 트랙만 */
  errors?: number
}

export interface StatsDevice {
  deviceId: string
  total: number
  /** 정상 트랙만 */
  errors?: number
  lastErrorAt?: string | null
}

export interface LogStats {
  track: Track
  from: string
  to: string
  computedAt: string
  bucketMs: number
  total: number
  /** 정상 트랙만(실패 트랙에는 없음 — 실패 줄의 레벨은 오류 지표로 쓰지 않는다) */
  errors?: number
  devices: StatsDevice[]
  buckets: StatsBucket[]
  /** 실패 트랙만: 실패 사유별 */
  reasons?: { reason: string; total: number }[]
  /** mock이면 true — 화면이 '개발용 Mock'을 붙인다 */
  mock: boolean
}

export type StatsState =
  | { kind: 'unavailable' }
  | { kind: 'idle' }
  | { kind: 'loading' }
  | { kind: 'done'; stats: LogStats }
  | { kind: 'error'; reason: StatsErrorReason; message: string }

/** unsupported는 다시 시도해도 결과가 같다(화면이 '다시 시도'를 숨김). STATS_CONFLICT는 결정 0055로 서버에서 없어졌다 */
export type StatsErrorReason = 'timeout' | 'memory' | 'busy' | 'unsupported' | 'other'
export const statsRetryable = (reason: StatsErrorReason): boolean => reason !== 'unsupported'

/** 계약 §2 auto 칸: ≤1시간 1분 · ≤6시간 5분 · ≤24시간 15분 · ≤7일 1시간 */
export function autoBucketMs(rangeMs: number): number {
  if (rangeMs <= 3_600_000) return 60_000
  if (rangeMs <= 6 * 3_600_000) return 300_000
  if (rangeMs <= 24 * 3_600_000) return 900_000
  return 3_600_000
}

/** 검색 요청 → 집계 요청(cursor · limit 제외 + bucket auto) */
export function statsRequest(search: LogSearchRequestDto): LogStatsRequestDto {
  const { cursor: _c, limit: _l, ...rest } = search
  void _c
  void _l
  return { ...rest, bucket: 'auto' }
}

const num = (v: unknown, name: string): number => {
  if (typeof v !== 'number' || !Number.isFinite(v)) throw new Error(`집계 응답 형식이 다릅니다(${name})`)
  return v
}
const str = (v: unknown, name: string): string => {
  if (typeof v !== 'string') throw new Error(`집계 응답 형식이 다릅니다(${name})`)
  return v
}

/** 응답 검증 · 변환. 모양이 다르면 던진다(조용히 0으로 바꾸지 않음). 불변식(합계 일치)도 확인한다 */
export function parseStats(value: unknown, track: Track): LogStats {
  if (!value || typeof value !== 'object') throw new Error('집계 응답 형식이 다릅니다')
  const o = value as Record<string, unknown>
  const failed = track === 'failed'
  if (!Array.isArray(o.devices) || !Array.isArray(o.buckets)) throw new Error('집계 응답 형식이 다릅니다(devices/buckets)')
  const stats: LogStats = {
    track, from: str(o.from, 'from'), to: str(o.to, 'to'), computedAt: str(o.computed_at, 'computed_at'),
    bucketMs: num(o.bucket_ms, 'bucket_ms'), total: num(o.total, 'total'),
    ...(failed ? {} : { errors: num(o.errors, 'errors') }),
    devices: o.devices.map((d: Record<string, unknown>) => ({
      deviceId: str(d.device_id, 'device_id'), total: num(d.total, 'devices.total'),
      ...(failed ? {} : { errors: num(d.errors, 'devices.errors'), lastErrorAt: d.last_error_at == null ? null : str(d.last_error_at, 'last_error_at') }),
    })),
    buckets: o.buckets.map((b: Record<string, unknown>) => ({
      start: str(b.start, 'start'), end: str(b.end, 'end'), total: num(b.total, 'buckets.total'),
      ...(failed ? {} : { errors: num(b.errors, 'buckets.errors') }),
    })),
    ...(failed && Array.isArray(o.reasons)
      ? { reasons: o.reasons.map((r: Record<string, unknown>) => ({ reason: str(r.failure_reason, 'failure_reason'), total: num(r.total, 'reasons.total') })) }
      : {}),
    mock: false,
  }
  const sum = (xs: { total: number }[]) => xs.reduce((s, x) => s + x.total, 0)
  if (sum(stats.devices) !== stats.total || sum(stats.buckets) !== stats.total) throw new Error('집계 응답의 합계가 맞지 않습니다')
  if (failed && (!stats.reasons || sum(stats.reasons) !== stats.total)) throw new Error('집계 응답의 합계가 맞지 않습니다(reasons)')
  return stats
}

/** 서버 오류 → 화면 상태 */
export function statsError(err: unknown): Extract<StatsState, { kind: 'error' }> {
  if (err instanceof ApiError) {
    // DSH-530: 화면 쪽 시간 제한(http/client timeout)도 시간 초과로 본다
    if (err.code === 'STATS_TIMEOUT' || err.status === 504 || err.kind === 'timeout') return { kind: 'error', reason: 'timeout', message: '집계 시간이 초과됐어요. 기간이나 장비를 좁혀 주세요.' }
    if (err.code === 'STATS_MEMORY_LIMIT') return { kind: 'error', reason: 'memory', message: '집계 범위가 너무 커요. 조건을 좁혀 주세요.' }
    if (err.code === 'STATS_BUSY') return { kind: 'error', reason: 'busy', message: '다른 집계가 진행 중이에요. 잠시 뒤 다시 시도하세요.' }
    if (err.status === 404) return { kind: 'error', reason: 'unsupported', message: '연결된 서버가 집계를 지원하지 않아요. 목록은 그대로 볼 수 있어요.' }
    return { kind: 'error', reason: 'other', message: `집계를 불러오지 못했어요(${err.status} ${err.code}).` }
  }
  return { kind: 'error', reason: 'other', message: err instanceof Error ? err.message : '집계를 불러오지 못했어요.' }
}

/** DSH-530: 공통 요청 계층(http/endpoints.ts — 응답 검사는 parseStats)으로 부른다. POST라 다시 보내지 않는다 */
export async function fetchStats(search: LogSearchRequestDto, track: Track, signal: AbortSignal): Promise<LogStats> {
  return callEndpoint(track === 'failed' ? failedLogStatsEndpoint : logStatsEndpoint, statsRequest(search), signal)
}
