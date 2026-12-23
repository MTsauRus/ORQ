import { logDataSchemas } from './log-data-schema.ts'
import type { DecodedLogDetail, JsonObject, JsonValue, KnownLogDetail, LogDetailRow, LogSearchResponseDto, LogSummaryRow } from './log-contract.ts'
import type { LogType, SearchCursor } from './log-row.ts'

export type DataRule = 'string' | 'number' | 'integer' | 'boolean' | 'null'
  | { array: DataRule } | { tuple: DataRule[] } | { union: DataRule[] }
  | { object: Record<string, { rule: DataRule; optional: boolean }> }

const promotedKeys = ['mth', 'result', 'err', 'reason', 'carrier_id', 'carrier', 'port_id', 'node', 'name']
const has = (object: object, key: PropertyKey) => Object.prototype.hasOwnProperty.call(object, key)
function object(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}
function json(value: unknown): value is JsonValue {
  return value === null || typeof value === 'string' || typeof value === 'boolean'
    || (typeof value === 'number' && Number.isFinite(value))
    || (Array.isArray(value) ? value.every(json) : object(value) && Object.values(value).every(json))
}
function jsonObject(value: unknown): value is JsonObject { return object(value) && Object.values(value).every(json) }
function iso(value: unknown): value is string {
  return typeof value === 'string' && /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z$/.test(value) && Number.isFinite(Date.parse(value))
}
function integer(value: unknown): value is number { return typeof value === 'number' && Number.isSafeInteger(value) }

function summary(value: unknown): value is LogSummaryRow {
  if (!object(value)) return false
  const strings = ['device_id', 'source', 'logger', 'level', 'grp', 'type', 'method', 'search_text', 'parse_error', 'log_family', 'log_type']
  const nullableStrings = ['result', 'err_text', 'reason', 'carrier_id', 'port_id', 'alarm_name']
  return strings.every((key) => typeof value[key] === 'string')
    && nullableStrings.every((key) => value[key] === null || typeof value[key] === 'string')
    && ['node', 'alarm_code'].every((key) => value[key] === null || integer(value[key]))
    && integer(value.offset) && value.offset >= 0
    && ['event_time', 'collected_at', 'stored_at'].every((key) => iso(value[key]))
    && (value.received_at === undefined || iso(value.received_at))
    && (value.is_error === 0 || value.is_error === 1)
    && (value.parse_status === 'VALID' || value.parse_status === 'INVALID')
    && (value.event_time_source === 'raw' || value.event_time_source === 'collected_at')
    && ['none', 'periodic', 'repeat'].includes(String(value.noise_class))
    && (value.storage_status === 'stored' || (value.storage_status === 'failed' && typeof value.failure_reason === 'string'))
}
function cursor(value: unknown): value is SearchCursor {
  return object(value) && iso(value.event_time) && typeof value.device_id === 'string' && typeof value.source === 'string'
    && integer(value.offset) && value.offset >= 0
}
export function parseLogSearchResponse(value: unknown): LogSearchResponseDto {
  if (!object(value) || !Array.isArray(value.rows)
    || !value.rows.every((row) => summary(row) && !has(row, 'raw') && !has(row, 'data'))
    || !(value.next_cursor === null || cursor(value.next_cursor))) {
    throw new Error('로그 목록 응답이 API 계약과 다릅니다.')
  }
  return { rows: value.rows, next_cursor: value.next_cursor }
}

/** Optional means absent, not null; arrays, tuples and nested objects are checked recursively. */
export function matchesDataRule(value: unknown, rule: DataRule): boolean {
  if (rule === 'null') return value === null
  if (rule === 'integer') return integer(value)
  if (rule === 'number') return typeof value === 'number' && Number.isFinite(value)
  if (typeof rule === 'string') return typeof value === rule
  if ('union' in rule) return rule.union.some((part) => matchesDataRule(value, part))
  if ('array' in rule) return Array.isArray(value) && value.every((item) => matchesDataRule(item, rule.array))
  if ('tuple' in rule) return Array.isArray(value) && value.length === rule.tuple.length && rule.tuple.every((item, i) => matchesDataRule(value[i], item))
  return object(value) && Object.entries(rule.object).every(([key, field]) =>
    has(value, key) ? matchesDataRule(value[key], field.rule) : field.optional)
}
function known(row: LogDetailRow): row is KnownLogDetail {
  if (!has(logDataSchemas, row.type) || row.grp !== row.type.split('/')[0]) return false
  // The membership test above precedes this catalog lookup; the data itself is recursively checked.
  const rule = logDataSchemas[row.type as LogType]
  return row.data !== null && !promotedKeys.some((key) => has(row.data!, key)) && matchesDataRule(row.data, rule)
}
export function parseLogDetail(value: unknown): DecodedLogDetail {
  if (!summary(value) || !object(value) || !(value.data === null || jsonObject(value.data)) || !(value.raw === null || typeof value.raw === 'string')) {
    throw new Error('로그 상세 응답이 API 계약과 다릅니다.')
  }
  const row: LogDetailRow = { ...value, data: value.data, raw: value.raw }
  if (row.parse_status === 'INVALID') return { kind: 'invalid', row }
  if (!has(logDataSchemas, row.type)) return { kind: 'unknown', row }
  return known(row) ? { kind: 'known', row } : { kind: 'schema-mismatch', row }
}
