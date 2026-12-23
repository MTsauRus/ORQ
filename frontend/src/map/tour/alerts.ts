// DSH-531 3D 견학: 이상 · 오류 알림(왼쪽 카드). 순수 모듈(Node 시험 가능). 장비 상태 API(5초 주기) 목록을 받을 때마다:
//   - 이상: 관제 상태가 '이상'이 아니다가 '이상'이 된 순간(빨강). 이유 = healthReason(알람 정지 · 오류 비율 · 반복 알람)
//   - 오류: 최근 오류 로그 수(recentErrors — 서버 오류 창 15분 안 ERROR · FATAL 줄 수)가 늘어난 순간(주황, 늘어난 수). 같은 순간 이상 알림이 난
//     기기는 이상 알림 하나로 충분해 오류 알림을 따로 만들지 않는다
// 처음 받은 목록에서 이미 이상인 기기는 하나하나 알리지 않고 '지금 이상 N대' 묶음 하나로(화면을 열자마자 수백 장이 쏟아지지 않게).
// 같은 기기 같은 종류의 옛 카드는 새 카드로 바꾼다. 보이는 카드는 가장 최근 MAX_CARDS 장(넘치면 '외 N건'), 카드는 TTL_MS 뒤 사라진다.
// 화면(TourAlerts)은 3D 위에 떠 있는 한 줄(가장 최근 + 전체 수)이고 누르면 목록이 뜬다(부품 패널을 밀지 않게 — 리뷰 2026-11-13).
import { controlOf, type ControlState } from '../../devices/controlState.ts'

export const MAX_CARDS = 1
export const TTL_MS = 30_000

export interface AlertRow {
  deviceId: string
  status?: string
  health?: string | null
  healthReason?: string | null
  sectionWait?: boolean
  recentErrors?: number
}

export type AlertKind = 'abnormal' | 'error'

export interface TourAlert {
  /** 카드 키(종류 + 기기 + 시각) */
  key: string
  kind: AlertKind
  deviceId: string
  /** 이상 이유(healthReason) */
  reason: string | null
  /** 오류: 늘어난 오류 로그 수 */
  count?: number
  at: number
  /** 처음 목록의 묶음 카드(지금 이상 N대) — deviceId 는 그중 첫 기기 */
  summary?: number
}

/** 이상 이유 → 화면 말(모르는 값은 그대로) */
export const REASON_LABEL: Record<string, string> = {
  'alarm-stop': '알람 정지',
  'error-rate': '오류 로그 비율 높음',
  'repeat-alarm': '같은 알람 반복',
}

const byNumber = (a: string, b: string) => a.localeCompare(b, undefined, { numeric: true })

export class AlertTracker {
  private prev: Map<string, { control: ControlState | null; errors: number }> | null = null
  private list: TourAlert[] = []

  /** 새 장비 상태 목록. 바뀐 알림 목록(최신이 위)을 돌려준다 */
  update(rows: readonly AlertRow[], now: number): TourAlert[] {
    const cur = new Map<string, { control: ControlState | null; errors: number }>()
    for (const r of rows) cur.set(r.deviceId, { control: controlOf(r), errors: r.recentErrors ?? 0 })
    if (this.prev === null) {
      const already = rows.filter((r) => cur.get(r.deviceId)!.control === 'abnormal').map((r) => r.deviceId).sort(byNumber)
      if (already.length) {
        const first = rows.find((r) => r.deviceId === already[0])!
        this.list = [{ key: `summary@${now}`, kind: 'abnormal', deviceId: already[0], reason: first.healthReason ?? null, at: now, summary: already.length }]
      }
    } else {
      const fresh: TourAlert[] = []
      for (const r of rows) {
        const c = cur.get(r.deviceId)!
        const p = this.prev.get(r.deviceId)
        if (c.control === 'abnormal' && p?.control !== 'abnormal') {
          fresh.push({ key: `abnormal:${r.deviceId}@${now}`, kind: 'abnormal', deviceId: r.deviceId, reason: r.healthReason ?? null, at: now })
        } else if (p && c.errors > p.errors) {
          fresh.push({ key: `error:${r.deviceId}@${now}`, kind: 'error', deviceId: r.deviceId, reason: null, count: c.errors - p.errors, at: now })
        }
      }
      // 이상이 먼저, 그 안에서 번호 순
      fresh.sort((a, b) => (a.kind === b.kind ? byNumber(a.deviceId, b.deviceId) : a.kind === 'abnormal' ? -1 : 1))
      const same = new Set(fresh.map((a) => `${a.kind}:${a.deviceId}`))
      this.list = [...fresh, ...this.list.filter((a) => a.summary !== undefined || !same.has(`${a.kind}:${a.deviceId}`))]
    }
    this.prev = cur
    return this.expire(now)
  }

  /** TTL 이 지난 카드를 빼고 지금 목록 */
  expire(now: number): TourAlert[] {
    this.list = this.list.filter((a) => now - a.at < TTL_MS)
    return this.list
  }

  dismiss(key: string): TourAlert[] {
    this.list = this.list.filter((a) => a.key !== key)
    return this.list
  }
}

/** 보일 카드(가장 최근 MAX_CARDS 장)와 넘친 수 */
export function visibleAlerts(list: readonly TourAlert[]): { shown: TourAlert[]; more: number } {
  return { shown: list.slice(0, MAX_CARDS), more: Math.max(0, list.length - MAX_CARDS) }
}
