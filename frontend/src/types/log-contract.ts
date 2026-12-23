import type { CommonLogFields, DataByType, GroupOf, LogSearchRequest, LogType, SearchColumns, SearchCursor } from './log-row.ts'

export type JsonValue = string | number | boolean | null | JsonValue[] | JsonObject
export interface JsonObject { [key: string]: JsonValue }
export type NoiseClass = 'none' | 'periodic' | 'repeat'
export type NoiseFilter = 'include' | 'exclude' | 'only'

/** REST uses ISO UTC timestamps, [from,to), at most 7 days, and limit 1..500. */
export type LogSearchRequestDto = LogSearchRequest & { noise?: NoiseFilter }

/** List rows deliberately contain neither raw nor data. Unknown events remain readable. */
export interface LogSummaryRow extends Omit<CommonLogFields, 'raw'>, Omit<SearchColumns, 'logger' | 'level'> {
  logger: string
  level: string
  grp: string
  type: string
  stored_at: string
  received_at?: string
  parse_status: 'VALID' | 'INVALID'
  parse_error: string
  event_time_source: 'raw' | 'collected_at'
  log_family: string
  log_type: string
  noise_class: NoiseClass
  storage_status: 'stored' | 'failed'
  failure_reason?: string
}

export interface LogSearchResponseDto {
  rows: LogSummaryRow[]
  next_cursor: SearchCursor | null
}

/** Detail data excludes the nine promoted keys; raw is reconstructed on demand. */
export interface LogDetailRow extends LogSummaryRow {
  data: JsonObject | null
  raw: string | null
}

/** This union is only exposed after validating the actual response at runtime. */
export type KnownLogDetail = {
  [T in LogType]: Omit<LogDetailRow, 'data' | 'grp' | 'type'> & { grp: GroupOf<T>; type: T; data: DataByType[T] }
}[LogType]

export type DecodedLogDetail =
  | { kind: 'known'; row: KnownLogDetail }
  | { kind: 'unknown' | 'invalid' | 'schema-mismatch'; row: LogDetailRow }
