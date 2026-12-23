// 지도 차량 갱신 간격. 실시간 지도는 requestAnimationFrame 마다 차량 전체 위치를 계산하고 그린다 — 120 Hz 모니터면 초당 120번.
// DSH-530: 대수가 많으면 새 데이터가 없어도 메인 스레드가 바쁘다. 차량 갱신을 **항상 초당 약 30번**으로
// 고정한다(DSH-529 는 무거울 때만 낮췄다). 시간으로 33 ms 를 자르면 144 Hz 처럼 나누어떨어지지 않는 화면에서 간격이 2 · 3 프레임으로
// 들쭉날쭉해 떨려 보이므로, rAF 시각 간격으로 화면 주사율을 재고 "N 프레임에 한 번"(60 Hz → 2, 120 Hz → 4, 144 Hz → 5)으로 고르게 건너뛴다.
// 위치 계산은 시각으로 하므로(프레임 수와 상관없음) 차량 속도는 그대로고, 움직임 갱신만 초당 30번이다. 카메라 이동은 지도가 따로 그린다.
// 화면과 분리한 순수 모듈(Node 시험 scripts/check-motion-counts.ts). 런타임 import 없음.

/** 목표 갱신 간격(ms) — 초당 30번 */
export const TARGET_INTERVAL_MS = 1000 / 30
/** 이보다 긴 rAF 간격(탭 전환 · 긴 작업)은 주사율 추정에 넣지 않는다 */
const MAX_FRAME_MS = 100

export interface FramePacer {
  /** 이번 프레임(requestAnimationFrame 시각)에 차량을 갱신할지 */
  due(now: number): boolean
  /** 갱신한 프레임의 스크립트 시간(ms) — 진단용(갱신 간격에는 쓰지 않는다) */
  record(ms: number): void
  /** 지금 몇 프레임에 한 번 갱신하는지(1 이면 매 프레임) */
  readonly stride: number
  /** 추정한 화면 프레임 간격(ms) */
  readonly frameMs: number
}

export function createFramePacer(target = TARGET_INTERVAL_MS): FramePacer {
  let frameMs = 1000 / 60
  let samples = 0
  let prev = Number.NaN
  let count = 0
  let stride = Math.max(1, Math.round(target / frameMs))
  return {
    due(now: number) {
      const dt = now - prev
      prev = now
      if (dt > 0 && dt < MAX_FRAME_MS) {
        // 처음 몇 프레임은 바로 따라가고, 그 뒤는 천천히(모니터 주사율은 잘 안 바뀐다)
        frameMs = samples < 10 ? (frameMs * samples + dt) / (samples + 1) : frameMs * 0.95 + dt * 0.05
        samples++
        // 경계(75 Hz 의 2.5 등)에서 2 · 3 을 오가며 들쭉날쭉하지 않게, 지금 값과 0.6 넘게 다를 때만 바꾼다
        const ideal = target / frameMs
        if (Math.abs(ideal - stride) > 0.6) stride = Math.max(1, Math.round(ideal))
      }
      const draw = count % stride === 0
      count++
      return draw
    },
    record() {},
    get stride() {
      return stride
    },
    get frameMs() {
      return frameMs
    },
  }
}
