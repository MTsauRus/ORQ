// DSH-531 3D 견학 — 약한 자동 품질(한 단계씩, 조금만): 그리는 간격이 예산(지금 프레임 상한 간격)을 한동안 넘으면 꾸밈의 자세한 부분 거리를 줄이고,
// 그래도 느리면 화면 배율을 한 칸 낮춘다. 그 아래로는 내리지 않는다(차량 LOD · 레일은 건드리지 않는다). 여유가 한동안 이어지면 한 단계씩 되돌린다.
// 순수 모듈(three.js · DOM 없음) — Node 시험 scripts/check-tour-quality.ts 가 쓴다.

/** 단계별 꾸밈 자세한 부분 거리(m): 0 = 그대로 · 1, 2 = 줄임 */
export const TOUR_QUALITY_DETAIL_M: readonly number[] = [60, 40, 40]
/** 단계별 화면 배율 상한: 2 단계에서만 한 칸 낮춘다 */
export const TOUR_QUALITY_PIXEL_RATIO: readonly number[] = [1.5, 1.5, 1.25]
/** 가장 낮은 단계 */
export const TOUR_QUALITY_MAX_LEVEL = 2
/** 느린지 보는 창(ms) · 되돌리기 전에 여유가 이어져야 하는 시간(ms) · 되돌리자마자 다시 느려졌을 때 기다리는 시간(ms) */
export const TOUR_QUALITY_WINDOW_MS = 2000
export const TOUR_QUALITY_UP_HOLD_MS = 5000
export const TOUR_QUALITY_BACKOFF_MS = 20000
/** 창 평균 간격이 예산의 이 배를 넘으면 느림 · 이 배 아래면 여유 */
export const TOUR_QUALITY_SLOW = 1.15
export const TOUR_QUALITY_OK = 1.06
/** 이보다 긴 간격(ms)은 멈춤(탭 전환 등)으로 보고 세지 않는다 */
const PAUSE_MS = 250

/** 그린 간격을 받아 품질 단계를 정한다(같은 입력 → 같은 결과) */
export class QualityStepper {
  level = 0
  private sum = 0
  private n = 0
  private span = 0
  /** 여유가 이어진 시간(ms) · 지금 필요한 여유 시간 · 마지막으로 올린 뒤 지난 시간 */
  private good = 0
  private hold = TOUR_QUALITY_UP_HOLD_MS
  private sinceUp = Infinity

  /** 그린 프레임 하나: gapMs = 앞 프레임과의 간격, budgetMs = 지금 프레임 상한 간격(60 fps → 16.7). 단계를 돌려준다 */
  push(gapMs: number, budgetMs: number): number {
    if (!(gapMs > 0) || gapMs > PAUSE_MS) {
      this.sum = this.n = this.span = 0
      return this.level
    }
    this.sum += gapMs / budgetMs
    this.n++
    this.span += gapMs
    this.sinceUp += gapMs
    if (this.span < TOUR_QUALITY_WINDOW_MS) return this.level
    const ratio = this.sum / this.n
    const span = this.span
    this.sum = this.n = this.span = 0
    if (ratio > TOUR_QUALITY_SLOW) {
      this.good = 0
      if (this.level < TOUR_QUALITY_MAX_LEVEL) {
        // 올리자마자(두 창 안에) 다시 느려졌으면 다음에는 더 오래 기다렸다 올린다
        this.hold = this.sinceUp <= TOUR_QUALITY_WINDOW_MS * 2.5 ? TOUR_QUALITY_BACKOFF_MS : TOUR_QUALITY_UP_HOLD_MS
        this.level++
      }
    } else if (ratio < TOUR_QUALITY_OK) {
      this.good += span
      if (this.level > 0 && this.good >= this.hold) {
        this.level--
        this.good = 0
        this.sinceUp = 0
      }
    } else this.good = 0
    return this.level
  }
}