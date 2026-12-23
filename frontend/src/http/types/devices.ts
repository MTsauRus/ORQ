// DSH-530 장비 상태 API 응답 모양(손으로 쓴 타입). 예전 위치(devices/deviceList.ts · devices/partStatus.ts)에서 다시 내보낸다. 런타임 코드 없음.

export type DeviceStatus = 'receiving' | 'silent' | 'error' | 'unknown' | 'hold'

/** GET /api/v1/devices 장비 한 행(openapi DeviceStatus) */
export interface DeviceRow {
  deviceId: string
  status: DeviceStatus
  lastReceivedAt: string | null
  lastEventAt: string | null
  lastStoredAt: string | null
  recentErrors: number
  /** DSH-524 최신 로그 상태: 저장 창 안에서 가장 늦게 발생한 줄의 레벨(창에 줄이 없거나 옛 서버면 없음) */
  lastLevel?: string | null
  /** DSH-524 관제 상태(판정 보류 · 미확인이면 null, 옛 서버면 없음) */
  health?: DeviceHealth | null
  /** 관제 상태의 이유 silent · alarm-stop · error-rate · repeat-alarm · ready · section-wait */
  healthReason?: string | null
  /** 실시간이 아는 마지막 MAIN 시퀀스 상태(READY · DRIVING · STOP …) */
  mainState?: string | null
  /** DSH-524 구간(통과) 대기 중이고 이상이 아님(옛 서버면 없음) */
  sectionWait?: boolean
}

/**
 * DSH-524 관제 상태(상단 바). 서버가 위에서부터 먼저 걸리는 하나로 판정한다 —
 * abnormal 무수신 · 알람 정지 중(마지막 MAIN 상태 STOP) · 최근 ERROR 줄 비율 높음 · caution 같은 차량 반복 알람 · idle MAIN READY 로 오래 머묾(명령 기다림) · normal 나머지
 */
export type DeviceHealth = 'abnormal' | 'caution' | 'idle' | 'normal'

export type DeviceHealthCounts = Record<DeviceHealth, number>

/** 판정 기준값(openapi DeviceThresholds) */
export interface DeviceThresholds {
  silentMs: number
  storeLagHoldMs: number
  errorWindowMs: number
  storeWindowMs: number
  /** DSH-524 반복 알람 창 · 횟수 · 대기 기준(옛 서버면 없음) */
  alarmWindowMs?: number
  repeatAlarms?: number
  readyIdleAfterMs?: number
  /** DSH-524 이상(오류 비율): 이 창 안 ERROR · FATAL 줄 비율이 errorRate 이상(창에 errorRateMinLines 줄 이상일 때) */
  errorRateWindowMs?: number
  errorRate?: number
  errorRateMinLines?: number
  /** DSH-524 마지막 수신이 이보다 오래된 장비는 목록 · 건수에서 빠진다(옛 서버면 없음) */
  activeWindowMs?: number
}

export interface DeviceCounts {
  total: number
  receiving: number
  silent: number
  error: number
  unknown: number
  hold: number
}

/** GET /api/v1/devices/summary */
export interface DevicesSummary {
  asOf: string
  receiptSource: 'live' | 'store'
  /** 실시간이 켜져 있지만 수신이 저장보다 늦거나 읽을 수 없어 저장 기준(store)으로 판정함 */
  liveFallback: boolean
  judgement: 'ok' | 'hold'
  storeDelayed: boolean
  storeLagMs: number | null
  counts: DeviceCounts
  /** DSH-524 관제 상태별 건수(판정 보류 · 미확인은 빠짐, 옛 서버면 없음) */
  health?: DeviceHealthCounts
  /** DSH-524 구간 대기 중이고 이상이 아닌 장비 수(옛 서버면 없음) */
  sectionWait?: number
  /** DSH-524 부터 요약에도 담긴다(옛 서버면 없음) */
  thresholds?: DeviceThresholds
}

/** GET /api/v1/devices */
export interface DevicesResponse extends DevicesSummary {
  storeWatermark: string | null
  thresholds: DeviceThresholds
  devices: DeviceRow[]
}

// ---------------------------------------------------------------- DSH-527 부품 상태(GET /api/v1/devices/{id}/parts)

export interface DeviceAlarm {
  code: string
  name?: string | null
  raisedAt: string
  clearedAt?: string | null
}

export interface DevicePartRow {
  id: string
  status: string
  reason: string
  updatedAt?: string | null
  activeAlarms: DeviceAlarm[]
  lastAlarm?: DeviceAlarm | null
}

export interface DevicePartsResponse {
  deviceId: string
  asOf: string
  /** 기기 단위로 판정할 수 없는 이유(hold · silent · inactive · no-live). 판정했으면 null */
  reason?: string | null
  parts: DevicePartRow[]
  otherAlarms: DeviceAlarm[]
  recentAlarmWindowMs: number
}
