// DSH-521 부품별 최근 로그 — 부품 ID 6개를 로그 이벤트 종류(type)로 잇는 잠정 대응표. 화면 · three.js에 기대지 않는 순수 모듈.
//
// - 표(schema/part-logs.json)와 알람 코드(schema/alarms.json)의 저장소 값은 지어낸 샘플이다.
// - 검색 요청의 types(POST /api/v1/logs/search, 최대 100개)로 서버에서 거른다.

import partLogs from '#schema/part-logs.json' with { type: 'json' }
import alarms from '#schema/alarms.json' with { type: 'json' }
import type { LogType } from '../../types/log-row.ts'
import type { OhtPartId } from './ohtParts.ts'

export const OHT_PART_LOG_TYPES = partLogs as unknown as Record<OhtPartId, readonly LogType[]>

/**
 * 부품별 알람 코드(ALM/ALARM data.code) — 서버 부품 판정(backend PartStatusJudge)과 같은 표에서 만든다.
 * 알람은 이벤트 종류가 하나(ALM/ALARM)라 종류 표(OHT_PART_LOG_TYPES)로는 부품을 가를 수 없어, 부품 로그를 볼 때 이 코드로 따로 찾는다.
 */
export const OHT_PART_ALARM_CODES = Object.fromEntries(Object.keys(OHT_PART_LOG_TYPES).map((part) => [
  part,
  Object.entries(alarms as Record<string, { part: string }>).filter(([, a]) => a.part === part).map(([code]) => Number(code)).sort((x, y) => x - y),
])) as unknown as Record<OhtPartId, readonly number[]>

/** 고른 부품의 알람 코드(부품을 고르지 않았으면 빈 목록 — 기기 전체 조회에 알람이 이미 들어 있다) */
export function partAlarmCodes(partId: OhtPartId | null): number[] {
  return partId ? [...OHT_PART_ALARM_CODES[partId]] : []
}

/** 부품을 고르지 않았으면 조건 없음(기기 전체), 골랐으면 그 부품의 이벤트 종류 */
export function partLogTypes(partId: OhtPartId | null): LogType[] | undefined {
  return partId ? [...OHT_PART_LOG_TYPES[partId]] : undefined
}
