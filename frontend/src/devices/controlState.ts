// DSH-524 관제 상태(상단 바 · 상태 필터 · 지도 OHT 색이 같이 쓴다): 이상 · 주행 · 구간 대기 · 무수신. 런타임 import 없음(Node 시험 scripts/check-devices.ts).
// 서버(장비 상태 API)의 관제 상태와 구간 대기 표시를 화면 4개로 묶는다(위에서부터 먼저 걸리는 하나) —
//   무수신    = 수신 없음(health abnormal 의 이유 silent, 수신 상태 silent)
//   이상      = 알람 정지 중 · 최근 ERROR 비율 높음(health abnormal 중 무수신이 아닌 것)
//   구간 대기 = 구간(통과) 허락을 기다리며 섬(서버 sectionWait — 이상이 아닌 장비만)
//   정상      = 나머지(반복 알람 · 명령 기다림 포함)
// 판정 보류 · 미확인(health 없음)은 어느 칸에도 들지 않는다.

export type ControlState = 'abnormal' | 'normal' | 'waiting' | 'silent'

/** 상단 바 칸 · 상태 필터 선택지 순서 */
export const CONTROL_ORDER: readonly ControlState[] = ['abnormal', 'normal', 'waiting', 'silent']

/** 이름과 색 — 상단 바 점과 지도 OHT 가 같은 색을 쓴다(unknown: 관제 상태를 모르는 지도 차량) */
export const CONTROL_STYLE: Record<ControlState | 'unknown', { label: string; color: string }> = {
  abnormal: { label: '이상', color: '#d64545' },
  normal: { label: '주행', color: '#3a9b67' },
  waiting: { label: '구간 대기', color: '#dba043' },
  silent: { label: '무수신', color: '#8b5cf6' },
  unknown: { label: '판정 없음', color: '#c8ced8' },
}

interface HealthRow {
  deviceId: string
  status?: string
  health?: string | null
  healthReason?: string | null
  sectionWait?: boolean
}

/** 한 장비의 관제 상태(모르면 null) */
export function controlOf(row: Omit<HealthRow, 'deviceId'>): ControlState | null {
  if (!row.health) return null
  if (row.healthReason === 'silent' || row.status === 'silent') return 'silent'
  if (row.health === 'abnormal') return 'abnormal'
  return row.sectionWait ? 'waiting' : 'normal'
}

/** 장비 ID → 관제 상태(모르는 장비는 빠짐) — 지도가 OHT 색을 고른다 */
export function controlStates(rows: readonly HealthRow[]): Map<string, ControlState> {
  const out = new Map<string, ControlState>()
  for (const r of rows) {
    const c = controlOf(r)
    if (c) out.set(r.deviceId, c)
  }
  return out
}

/**
 * 지도용: 장비 상태 목록에 있는 장비 전부의 색(판정 보류 · 미확인은 unknown — 회색). 목록에 없는 장비는 빠진다.
 * 서버는 activeWindow(5분) 넘게 조용한 장비를 목록에서 빼지만 실시간 위치 쪽은 그 차량을 계속 갖고 있어서,
 * 지도는 이 맵에 없는 차량을 그리지 않는다(지난 실험의 차량이 회색으로 남던 문제 — FIX-1112).
 */
export function mapControls(rows: readonly HealthRow[]): Map<string, ControlState | 'unknown'> {
  const out = new Map<string, ControlState | 'unknown'>()
  for (const r of rows) out.set(r.deviceId, controlOf(r) ?? 'unknown')
  return out
}

/** 상태 필터: 그 관제 상태인 장비 ID */
export function controlIds(rows: readonly HealthRow[], state: ControlState): Set<string> {
  const out = new Set<string>()
  for (const r of rows) if (controlOf(r) === state) out.add(r.deviceId)
  return out
}

/**
 * 상단 바 건수. 서버 요약의 관제 상태 4개 건수 · 수신 상태 무수신 건수 · 구간 대기 건수로 — 무수신 장비는 서버에서 늘 health abnormal(이유 silent),
 * 구간 대기는 이상이 아닌 장비만이다. 판정 보류 · 옛 서버(health 없음)면 null(모름 — 0 으로 보이면 '이상 없음'으로 읽힌다).
 * 구간 대기 건수를 주지 않는 서버면 구간 대기만 모름(null)이고 그 장비는 정상에 든다
 */
export function controlCounts(s: {
  judgement: string
  counts: { silent: number }
  health?: { abnormal: number; caution: number; idle: number; normal: number }
  sectionWait?: number
} | null | undefined): Record<ControlState, number | null> | null {
  if (!s || !s.health || s.judgement === 'hold') return null
  const silent = s.counts.silent
  const waiting = typeof s.sectionWait === 'number' ? s.sectionWait : null
  return {
    abnormal: Math.max(0, s.health.abnormal - silent),
    normal: Math.max(0, s.health.caution + s.health.idle + s.health.normal - (waiting ?? 0)),
    waiting,
    silent,
  }
}
