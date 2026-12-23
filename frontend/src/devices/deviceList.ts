import type { DeviceRow, DeviceStatus, DevicesSummary } from '../http/types/devices.ts'
import { CONTROL_STYLE, controlCounts, type ControlState } from './controlState.ts'

// DSH-505 기기 상태 표의 순수 규칙(화면과 분리 — Node 시험 scripts/check-devices.ts). 서버가 판정한 상태를 그대로 쓰고,
// 화면은 거르기 · 검색 · 정렬 · 페이지만 한다(5,000대를 한 번에 받아 브라우저에서). 런타임 import 없음.

// DSH-530 API 응답 모양은 http/types/devices.ts로 옮겼다. 기존 import가 그대로 되게 다시 내보낸다.
export type { DeviceCounts, DeviceHealth, DeviceHealthCounts, DeviceRow, DeviceStatus, DevicesResponse, DevicesSummary, DeviceThresholds } from '../http/types/devices.ts'

/** 상태 표시: 색만으로 구분하지 않게 글자를 같이(화면 구성안 — 무수신 주황 · 미확인 회색) */
export const DEVICE_STATUS_STYLE: Record<DeviceStatus, { label: string; tone: 'ok' | 'warn' | 'error' | 'muted' }> = {
  receiving: { label: '수신 중', tone: 'ok' },
  silent: { label: '무수신', tone: 'warn' },
  error: { label: '이상', tone: 'error' },
  unknown: { label: '미확인', tone: 'muted' },
  hold: { label: '판정 보류', tone: 'muted' },
}

/** 상단 바 관제 상태 칸 하나(DSH-524 이상 · 주행 · 구간 대기 · 무수신) */
export interface HealthCell {
  key: ControlState
  label: string
  /** 칸 점 색 — 지도 OHT 와 같은 색(controlState CONTROL_STYLE) */
  color: string
  /** 건수, 모르면(조회 전 · 옛 서버 · 판정 보류) null */
  count: number | null
  /** 판정 기준(툴팁) */
  rule: string
}

/** 0.002 → '0.2%' (소수 둘째 자리까지, 끝 0 없앰) */
const percentText = (r: number) => `${Number((r * 100).toFixed(2))}%`

const secondsText = (ms: number) => (ms % 60_000 === 0 ? `${ms / 60_000}분` : `${ms / 1000}초`)

/**
 * DSH-524 상단 바 이상 · 주행 · 구간 대기 · 무수신 칸(이 순서). 기준 문구는 서버 기준값으로 만들고, 옛 서버면 기본값(10초)으로 쓴다.
 * 오류 비율은 서버가 기준값을 줄 때만 문구에 넣는다(옛 서버는 판정하지 않음). 판정 보류면 건수를 모른다(null)
 */
export function healthCells(s: DevicesSummary | null | undefined): HealthCell[] {
  const t = s?.thresholds
  const silent = secondsText(t?.silentMs ?? 10_000)
  const errorRate =
    t?.errorRateWindowMs && t.errorRate
      ? ` · ${secondsText(t.errorRateWindowMs)} 안 ERROR 줄 ${percentText(t.errorRate)} 이상(${(t.errorRateMinLines ?? 1).toLocaleString()}줄 넘게 받은 차량)`
      : ''
  const counts = controlCounts(s)
  const cell = (key: ControlState, rule: string): HealthCell => ({ key, label: CONTROL_STYLE[key].label, color: CONTROL_STYLE[key].color, count: counts ? counts[key] : null, rule })
  return [
    cell('abnormal', `알람 정지 중(마지막 MAIN 상태 STOP)${errorRate}`),
    cell('normal', '이상 · 구간 대기 · 무수신이 아닌 받는 중인 차량(반복 알람 · 명령 기다림 포함)'),
    cell('waiting', '구간(ZCU 합류 · 교차) 통과 허락을 기다리며 선 차량'),
    cell('silent', `${silent} 넘게 로그를 받지 못한 차량`),
  ]
}

export type DeviceSortKey = 'deviceId' | 'status' | 'lastReceivedAt' | 'recentErrors'

export interface DeviceListQuery {
  /** 장비 ID 부분 일치(대소문자 무시, 앞뒤 공백 무시) */
  search: string
  /** 빈 문자열이면 전체 */
  status: DeviceStatus | ''
  /** 이 장비들만(상태 필터 — DSH-524). null 이면 거르지 않는다 */
  ids: ReadonlySet<string> | null
  sort: DeviceSortKey
  desc: boolean
  /** 0부터 */
  page: number
  pageSize: number
}

export const DEFAULT_DEVICE_QUERY: DeviceListQuery = { search: '', status: '', ids: null, sort: 'status', desc: false, page: 0, pageSize: 50 }

/** 상태 정렬 순서: 볼 일이 많은 것부터(무수신 → 이상 → 미확인 → 판정 보류 → 수신 중) */
const STATUS_ORDER: Record<DeviceStatus, number> = { silent: 0, error: 1, unknown: 2, hold: 3, receiving: 4 }

const time = (s: string | null) => (s === null ? Number.NEGATIVE_INFINITY : Date.parse(s))

function compare(a: DeviceRow, b: DeviceRow, key: DeviceSortKey): number {
  switch (key) {
    case 'deviceId':
      return a.deviceId < b.deviceId ? -1 : a.deviceId > b.deviceId ? 1 : 0
    case 'status':
      return STATUS_ORDER[a.status] - STATUS_ORDER[b.status]
    case 'lastReceivedAt':
      return time(a.lastReceivedAt) - time(b.lastReceivedAt)
    case 'recentErrors':
      return a.recentErrors - b.recentErrors
  }
}

export interface DeviceListPage {
  rows: DeviceRow[]
  /** 거른 뒤 행 수 */
  matched: number
  /** 실제로 보여 주는 페이지(범위를 넘으면 마지막 페이지로) */
  page: number
  pages: number
}

/** 거르기 → 정렬(같으면 장비 ID 오름차순 — 순서가 폴링마다 흔들리지 않게) → 페이지 */
export function listDevices(all: readonly DeviceRow[], q: DeviceListQuery): DeviceListPage {
  const needle = q.search.trim().toLowerCase()
  const matched = all.filter((d) => (q.status === '' || d.status === q.status) && (q.ids === null || q.ids.has(d.deviceId)) && (needle === '' || d.deviceId.toLowerCase().includes(needle)))
  const dir = q.desc ? -1 : 1
  matched.sort((a, b) => dir * compare(a, b, q.sort) || compare(a, b, 'deviceId'))
  const size = Math.max(1, q.pageSize)
  const pages = Math.max(1, Math.ceil(matched.length / size))
  const page = Math.min(Math.max(0, q.page), pages - 1)
  return { rows: matched.slice(page * size, (page + 1) * size), matched: matched.length, page, pages }
}

/** '3초 전' · '2분 5초 전' · '1시간 4분 전'(서버 판정 시각 기준). 없으면 '—' */
export function sinceLabel(asOf: string, t: string | null): string {
  if (t === null) return '—'
  const s = Math.max(0, Math.round((Date.parse(asOf) - Date.parse(t)) / 1000))
  if (s < 60) return `${s}초 전`
  const m = Math.floor(s / 60)
  return m < 60 ? `${m}분 ${s % 60}초 전` : `${Math.floor(m / 60)}시간 ${m % 60}분 전`
}
