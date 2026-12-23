// DSH-530 로그 조회 API 요청 · 응답 모양(손으로 쓴 타입). 검색 요청 · 응답 · 상세의 원본 계약은 types/log-contract.ts(서버 계약 그대로)에 있고
// 여기서 다시 내보낸다. 앞뒤 로그(context) · 기간 요약(summary) · 집계 요청은 여기서 정의한다. 런타임 코드 없음.
import type { LogSearchRequestDto, NoiseClass } from '../../types/log-contract.ts'

export type {
  DecodedLogDetail, LogDetailRow, LogSearchRequestDto, LogSearchResponseDto, LogSummaryRow, NoiseClass, NoiseFilter,
} from '../../types/log-contract.ts'
export type { SearchCursor } from '../../types/log-row.ts'

/** 저장 위치(정상 저장 · 적재 실패) */
export type StorageStatus = 'stored' | 'failed'

/** GET /api/v1/logs/detail 쿼리 */
export interface LogDetailQuery {
  device_id: string
  source: string
  offset: number
  storage_status: StorageStatus
}

/** GET /api/v1/logs/context 쿼리(기준 줄 · 앞뒤 줄 수) */
export interface LogContextQuery {
  deviceId: string
  source: string
  offset: number
  before: number
  after: number
}

/** GET /api/v1/logs/context 목록 행(서버 ListItem, camelCase) */
export interface ContextItem {
  deviceId: string
  source: string
  offset: number
  eventTime: string
  eventTimeSource: string
  logFamily: string
  logType: string
  level: string
  eventGroup: string
  eventName: string
  parseStatus: string
  parseError: string
  summary: string
}

/** GET /api/v1/logs/context 응답(검사 뒤) */
export interface ContextView {
  anchor: ContextItem
  /** 시간순 */
  before: ContextItem[]
  /** 시간순 */
  after: ContextItem[]
  moreBefore: boolean
  moreAfter: boolean
}

/** GET /api/v1/logs/summary 쿼리. deviceId가 없으면 전체 */
export interface LogSummaryQuery {
  from: string
  to: string
  deviceId?: string
}

/** GET /api/v1/logs/summary 응답 */
export interface LogSummary {
  deviceId: string | null
  from: string
  to: string
  total: number
  byParseStatus: Record<string, number>
  /** 분류 규칙 버전(예: noise-v1) */
  noiseRules: string
  /** none · periodic · repeat 세 키가 항상 있고 합은 total */
  byNoiseClass: Record<NoiseClass, number>
  /** DSH-524 레벨별 건수(INFO · WARN · ERROR · FATAL …, 레벨 없는 줄은 NONE). 옛 서버는 없음 */
  byLevel?: Record<string, number>
}

/** POST /api/v1/logs/search/stats · /failures/search/stats 요청: 검색 요청에서 cursor · limit을 빼고 bucket을 더한 것 */
export type LogStatsRequestDto = Omit<LogSearchRequestDto, 'cursor' | 'limit'> & { bucket: 'auto' }
