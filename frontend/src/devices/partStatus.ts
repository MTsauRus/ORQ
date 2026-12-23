// DSH-527 기기 상세 부품 상태 — 부품 상태 API(GET /api/v1/devices/{id}/parts) 응답을 부품 목록 · 3D 모델이 쓰는 모양으로 바꾼다.
// 화면 · three.js 와 분리한 순수 모듈(Node 시험 scripts/check-part-status.ts). 런타임 import 는 부품 계약(ohtParts.ts)과 시각 표시(vehicleSummary.ts)만.
// 판정은 서버가 한다(알람 코드 → 부품): 이상 = 그 부품 알람이 해제 전, 주의 = 최근 창 안에 해제됨, 정상 = 수신 중이고 해당 없음.
// 응답이 없거나 모르는 값이면 지어내지 않고 확인 불가로 둔다.

import type { DeviceAlarm, DevicePartRow, DevicePartsResponse } from '../http/types/devices.ts'
import { OHT_PARTS, isOhtPartId, type OhtPartId, type OhtPartStatuses, type OhtPartTone } from '../map/oht3d/ohtParts.ts'
import { clock, type PartStatus } from '../map/position/vehicleSummary.ts'

// DSH-530 API 응답 모양은 http/types/devices.ts로 옮겼다. 기존 import가 그대로 되게 다시 내보낸다.
export type { DeviceAlarm, DevicePartRow, DevicePartsResponse } from '../http/types/devices.ts'

/** 부품 상태 조회 간격(서버 판정 캐시 2초보다 길게) */
export const PART_REFRESH_MS = 3_000

/** 기기 단위로 판정할 수 없는 이유 → 안내 */
export const PART_UNKNOWN_REASON: Record<string, string> = {
  hold: '판정 보류 중',
  silent: '무수신 — 최근 받은 로그 없음',
  inactive: '5분 넘게 받은 로그 없음',
  'no-live': '실시간 기록 없음',
}

const TONES: readonly OhtPartTone[] = ['ok', 'warn', 'error', 'unknown']
const toneOf = (v: string): OhtPartTone => ((TONES as readonly string[]).includes(v) ? (v as OhtPartTone) : 'unknown')

function time(iso: string | null | undefined): number | undefined {
  if (!iso) return undefined
  const t = Date.parse(iso)
  return Number.isFinite(t) ? t : undefined
}

/** 알람 한 건 이름: "9007 SAMPLE_CLAW_TIMEOUT"(이름이 없으면 코드만) */
export function alarmLabel(a: DeviceAlarm): string {
  return a.name ? `${a.code} ${a.name}` : a.code
}

/** 부품 한 줄의 판정 근거 */
export function partNote(row: DevicePartRow, windowMs: number): string {
  const minutes = Math.round(windowMs / 60_000)
  switch (row.reason) {
    case 'alarm-active': {
      const a = row.activeAlarms[row.activeAlarms.length - 1]
      const at = time(a?.raisedAt)
      const more = row.activeAlarms.length > 1 ? ` 외 ${row.activeAlarms.length - 1}건` : ''
      return a ? `알람 ${alarmLabel(a)} 발생 중${at !== undefined ? ` · ${clock(at)}부터` : ''}${more}` : '알람 발생 중'
    }
    case 'recent-alarm': {
      const a = row.lastAlarm
      const at = time(a?.clearedAt ?? a?.raisedAt)
      return a ? `알람 ${alarmLabel(a)}${at !== undefined ? ` ${clock(at)}` : ''} 해제 · ${minutes}분 동안 주의` : `최근 ${minutes}분 안 알람`
    }
    case 'no-alarm':
      return `최근 ${minutes}분 알람 없음`
    default:
      return PART_UNKNOWN_REASON[row.reason] ?? '상태를 알 수 없음'
  }
}

/** 응답 → 부품 6개(이름 · 순서는 부품 계약 그대로). 응답에 없는 부품 · 모르는 상태는 확인 불가 */
export function partsFromResponse(res: DevicePartsResponse): PartStatus[] {
  const byId = new Map<OhtPartId, DevicePartRow>()
  for (const p of res.parts ?? []) if (isOhtPartId(p.id)) byId.set(p.id, p)
  return OHT_PARTS.map((def) => {
    const row = byId.get(def.id)
    if (!row) return { id: def.id, name: def.name, tone: 'unknown', note: '부품 상태 응답에 없음' }
    return { id: def.id, name: def.name, tone: toneOf(row.status), updatedAt: time(row.updatedAt), note: partNote(row, res.recentAlarmWindowMs) }
  })
}

/** 응답을 받지 못했을 때(불러오는 중 · 실패) — 6개 모두 확인 불가, 그 이유를 근거로 */
export function unknownParts(note: string): PartStatus[] {
  return OHT_PARTS.map((def) => ({ id: def.id, name: def.name, tone: 'unknown', note }))
}

/** 3D 모델 색(부품 ID → 상태) */
export function partTones(parts: readonly PartStatus[]): OhtPartStatuses {
  const out = Object.fromEntries(OHT_PARTS.map((p) => [p.id, 'unknown'])) as OhtPartStatuses
  for (const p of parts) out[p.id] = p.tone
  return out
}

/** 부품에 잇지 못한 열린 알람 안내(없으면 null) */
export function otherAlarmsNote(res: DevicePartsResponse | null): string | null {
  const list = res?.otherAlarms ?? []
  if (!list.length) return null
  return `부품을 정하지 못한 알람 발생 중: ${list.map(alarmLabel).join(', ')}`
}
