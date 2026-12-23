// DSH-503 로그 조회 분류 조건(서버에서 거름)과 장비 통합 타임라인(앞뒤 로그) 합치기 — 화면 없는 순수 로직.
// 분류 조건: POST /api/v1/logs/search 의 loggers · levels · groups · only_errors. 같은 종류 안은 OR, 종류끼리는 AND.
// 빈 배열은 서버가 400으로 거절하므로 고른 것이 없으면 필드를 보내지 않는다.

import type { ContextItem, ContextView } from '../http/types/logs.ts'
import type { LogGroup, LogLevel, LoggerName } from '../types/log-row.ts'
import { logLogger } from '../schema/names.ts'

/** 로그 종류 9종(파일 로거). 원장 DSH-503 "9종 분류". 코드에는 샘플 이름, 실제 스키마로 빌드하면 names.json 의 실제 이름 */
export const LOGGERS: readonly LoggerName[] = (['MAIN_A', 'MAIN_B', 'MAIN_C', 'MAIN_D', 'SIDEA', 'SIDEB', 'SIDEC', 'SIDED', 'SIDEE'] as const)
  .map((l) => logLogger(l) as LoggerName)
export const LEVELS: readonly LogLevel[] = ['DEBUG', 'INFO', 'WARN', 'ERROR', 'FATAL']
/** 이벤트 그룹 10종과 한글 이름(log-row.ts LogGroup 주석과 같음) */
export const GROUPS: readonly { code: LogGroup; label: string }[] = [
  { code: 'SEQ', label: '시퀀스' },
  { code: 'TRF', label: '반송' },
  { code: 'MOT', label: '주행·모터' },
  { code: 'POS', label: '위치' },
  { code: 'SAF', label: '안전' },
  { code: 'ALM', label: '알람' },
  { code: 'HTH', label: '건전성' },
  { code: 'COM', label: '통신' },
  { code: 'MGT', label: '관리' },
  { code: 'DEV', label: '개발·성능' },
]

export interface LogFilters {
  loggers: LoggerName[]
  levels: LogLevel[]
  groups: LogGroup[]
  /** ERROR · FATAL 또는 result='fail' 인 행만(서버 is_error) */
  onlyErrors: boolean
}

export const EMPTY_FILTERS: LogFilters = { loggers: [], levels: [], groups: [], onlyErrors: false }

/** 목록에 있으면 빼고 없으면 넣는다. 순서는 기준 목록(order) 순서로 맞춘다 */
export function toggle<T>(list: readonly T[], value: T, order: readonly T[]): T[] {
  const next = list.includes(value) ? list.filter((v) => v !== value) : [...list, value]
  return order.filter((v) => next.includes(v))
}

export function activeCount(f: LogFilters): number {
  return f.loggers.length + f.levels.length + f.groups.length + (f.onlyErrors ? 1 : 0)
}

/** 검색 요청에 더할 필드. 고르지 않은 종류는 아예 넣지 않는다 */
export function filterRequest(f: LogFilters): {
  loggers?: LoggerName[]
  levels?: LogLevel[]
  groups?: LogGroup[]
  only_errors?: true
} {
  return {
    ...(f.loggers.length ? { loggers: [...f.loggers] } : {}),
    ...(f.levels.length ? { levels: [...f.levels] } : {}),
    ...(f.groups.length ? { groups: [...f.groups] } : {}),
    ...(f.onlyErrors ? { only_errors: true as const } : {}),
  }
}

/** 결과 머리줄 · 빈 결과 안내용 한 줄 설명. 조건이 없으면 빈 문자열 */
export function describeFilters(f: LogFilters): string {
  const parts: string[] = []
  if (f.loggers.length) parts.push(`종류 ${f.loggers.join('·')}`)
  if (f.levels.length) parts.push(`레벨 ${f.levels.join('·')}`)
  if (f.groups.length) parts.push(`그룹 ${f.groups.join('·')}`)
  if (f.onlyErrors) parts.push('오류만')
  return parts.join(' · ')
}

// ---------------------------------------------------------------- 장비 통합 타임라인(앞뒤 로그)

// DSH-530 API 응답 모양(ContextItem · ContextView)은 http/types/logs.ts로 옮겼다. 기존 import가 그대로 되게 다시 내보낸다.
export type { ContextItem, ContextView } from '../http/types/logs.ts'

export const contextKey = (r: Pick<ContextItem, 'deviceId' | 'source' | 'offset'>) => `${r.deviceId}|${r.source}|${r.offset}`

function str(o: Record<string, unknown>, k: string, required = false): string {
  const v = o[k]
  if (typeof v === 'string') return v
  if (v == null && !required) return ''
  throw new Error(`앞뒤 로그 응답 형식이 다릅니다(${k})`)
}

function item(v: unknown): ContextItem {
  if (!v || typeof v !== 'object') throw new Error('앞뒤 로그 응답 형식이 다릅니다(행)')
  const o = v as Record<string, unknown>
  if (typeof o.offset !== 'number' || !Number.isSafeInteger(o.offset)) throw new Error('앞뒤 로그 응답 형식이 다릅니다(offset)')
  return {
    deviceId: str(o, 'deviceId', true), source: str(o, 'source', true), offset: o.offset,
    eventTime: str(o, 'eventTime', true), eventTimeSource: str(o, 'eventTimeSource'),
    logFamily: str(o, 'logFamily'), logType: str(o, 'logType'), level: str(o, 'level'),
    eventGroup: str(o, 'eventGroup'), eventName: str(o, 'eventName'),
    parseStatus: str(o, 'parseStatus'), parseError: str(o, 'parseError'), summary: str(o, 'summary'),
  }
}

/** 응답 검증 · 변환. 모양이 다르면 던진다(조용히 빈 목록으로 바꾸지 않음) */
export function parseContext(value: unknown): ContextView {
  if (!value || typeof value !== 'object') throw new Error('앞뒤 로그 응답 형식이 다릅니다')
  const o = value as Record<string, unknown>
  if (!Array.isArray(o.before) || !Array.isArray(o.after)) throw new Error('앞뒤 로그 응답 형식이 다릅니다(before/after)')
  return {
    anchor: item(o.anchor), before: o.before.map(item), after: o.after.map(item),
    moreBefore: o.moreBefore === true, moreAfter: o.moreAfter === true,
  }
}

/**
 * 끝 줄을 기준으로 더 불러온 결과를 이어 붙인다.
 * 'before': 지금 가장 앞 줄(view.before[0] 또는 anchor)을 기준으로 부른 응답의 before를 앞에 붙인다.
 * 'after': 지금 가장 뒤 줄을 기준으로 부른 응답의 after를 뒤에 붙인다. 이미 있는 줄은 빼고 more 값은 새 응답을 따른다.
 */
export function extendContext(view: ContextView, more: ContextView, side: 'before' | 'after'): ContextView {
  const seen = new Set([...view.before, view.anchor, ...view.after].map(contextKey))
  if (side === 'before') {
    const added = more.before.filter((r) => !seen.has(contextKey(r)))
    return { ...view, before: [...added, ...view.before], moreBefore: more.moreBefore }
  }
  const added = more.after.filter((r) => !seen.has(contextKey(r)))
  return { ...view, after: [...view.after, ...added], moreAfter: more.moreAfter }
}

/** 더 불러올 때 기준으로 쓸 끝 줄 */
export function edgeOf(view: ContextView, side: 'before' | 'after'): ContextItem {
  if (side === 'before') return view.before[0] ?? view.anchor
  return view.after[view.after.length - 1] ?? view.anchor
}

// ---------------------------------------------------------------- 기준 옮기기(앞뒤 목록 안 탐색)

export type AnchorRef = Pick<ContextItem, 'deviceId' | 'source' | 'offset'>

/**
 * 앞뒤 목록에서 다른 줄을 기준으로 옮긴 기록. 첫 칸은 처음 고른 줄이고 비지 않는다.
 * 지금 기준과 같은 줄을 다시 고르면 그대로 둔다(같은 요청을 또 보내지 않음).
 */
export function pushAnchor(trail: readonly AnchorRef[], next: AnchorRef): AnchorRef[] {
  const cur = trail[trail.length - 1]
  if (cur && contextKey(cur) === contextKey(next)) return [...trail]
  return [...trail, { deviceId: next.deviceId, source: next.source, offset: next.offset }]
}

/** 바로 전 기준으로. 처음 고른 줄은 빼지 않는다 */
export function popAnchor(trail: readonly AnchorRef[]): AnchorRef[] {
  return trail.length > 1 ? trail.slice(0, -1) : [...trail]
}

// ---------------------------------------------------------------- 오류 모아보기(DSH-522)

/**
 * 오류 모아보기의 조건: 레벨 ERROR · FATAL, 경고 포함이면 WARN도. 레벨 조건이라 경고를 켜면 결과가 늘기만 한다(빠지는 줄 없음).
 * 레벨이 INFO인 '실패 결과(result=fail)' 줄은 대상이 아니다 — 로그 조회의 '오류만'(only_errors)으로 본다.
 */
export function errorFilters(withWarn: boolean): LogFilters {
  return { ...EMPTY_FILTERS, levels: withWarn ? ['WARN', 'ERROR', 'FATAL'] : ['ERROR', 'FATAL'] }
}

/** 지금 조건에 WARN이 들어 있는가(경고 포함 체크 상태) */
export const warnIncluded = (f: LogFilters) => f.levels.includes('WARN')
