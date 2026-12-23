// DSH-531 3D 견학 — OHT 경고등(지붕 위 등 + 앞뒤 보조등): 관제 색이 이상(abnormal)인 차량만 깜빡인다. 순수 모듈(three.js · DOM 없음) —
// Node 시험 scripts/check-tour-beacon.ts 가 쓴다. 그리기는 tourEngine.ts(beaconOff · beaconNear · beaconMid).

/** 경고등이 깜빡이는 횟수(초당). 켜짐 · 꺼짐이 반반(2 Hz → 0.25초 켜짐 · 0.25초 꺼짐) */
export const TOUR_BEACON_BLINK_HZ = 2
/** 한 주기에서 켜져 있는 비율 */
export const TOUR_BEACON_DUTY = 0.5

/** 그 시각(ms — 그리기 루프 시계)에 경고등이 켜져 있는지. 시각만으로 정해져 그리는 횟수(60 · 30 fps)와 상관없이 박자가 같다 */
export function beaconOn(nowMs: number, hz = TOUR_BEACON_BLINK_HZ, duty = TOUR_BEACON_DUTY): boolean {
  if (!(hz > 0)) return true
  const phase = (nowMs * hz) / 1000
  return phase - Math.floor(phase) < duty
}

/** 경고등을 깜빡일 차량인지: 관제 판정이 이상(abnormal)일 때만 */
export function beaconLit(control: string | undefined | null): boolean {
  return control === 'abnormal'
}