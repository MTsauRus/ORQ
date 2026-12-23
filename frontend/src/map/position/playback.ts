// 로그 시각 기준 재생 시계(DSH-514). 화면 프레임 수와 상관없이 '실제 흐른 시간 × 배속'만큼 로그 시각이 간다.
// 끝에 닿으면 멈춘다(로그 뒤로 시간을 늘리지 않음). 런타임 import 없음(Node 검사 스크립트).

export const PLAYBACK_SPEEDS = [1, 2, 5, 10] as const
export type PlaybackSpeed = (typeof PLAYBACK_SPEEDS)[number]

export class PlaybackClock {
  readonly start: number
  readonly end: number
  private t: number
  private rate: PlaybackSpeed = 1
  private running = false
  /** 마지막으로 시간을 반영한 벽시계(ms, performance.now) */
  private lastNow: number | null = null

  constructor(start: number, end: number) {
    this.start = start
    this.end = Math.max(start, end)
    this.t = start
  }

  get time() {
    return this.t
  }
  get speed() {
    return this.rate
  }
  get playing() {
    return this.running
  }

  /** 끝에서 누르면 처음부터. */
  play(now: number) {
    if (this.t >= this.end) this.t = this.start
    this.running = true
    this.lastNow = now
  }

  pause(now?: number) {
    if (now !== undefined) this.tick(now)
    this.running = false
    this.lastNow = null
  }

  /** 타임라인 이동. 재생 중이면 그 자리부터 이어서 재생. */
  seek(t: number, now?: number) {
    this.t = Math.min(this.end, Math.max(this.start, t))
    if (this.running) this.lastNow = now ?? this.lastNow
  }

  /** 배속 변경. 그 전까지 흐른 시간은 이전 배속으로 반영한다. */
  setSpeed(speed: PlaybackSpeed, now: number) {
    this.tick(now)
    this.rate = speed
  }

  /** 벽시계 now까지 진행하고 지금 로그 시각을 돌려준다. */
  tick(now: number): number {
    if (this.running && this.lastNow !== null) {
      const dt = Math.max(0, now - this.lastNow)
      this.t = Math.min(this.end, this.t + dt * this.rate)
      if (this.t >= this.end) {
        this.running = false
        this.lastNow = null
        return this.t
      }
    }
    if (this.running) this.lastNow = now
    return this.t
  }
}
