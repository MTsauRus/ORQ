// 실시간 위치 표시 지연(DSH-514). 받은 이벤트를 바로 계산기에 넣지 않고 잠깐 모았다가, 화면은 '서버 시각 − D' 시점의 위치를 보여 준다.
// 왜: 실제 수집 경로(장비 로그 → Fluent Bit → 수집 서버 → Kafka → 실시간 API)에서 발생 → 수신이 p50 약 2.4 ~ 3초 걸린다(DSH-516 result §3-2).
// 계산기는 마지막 관측 뒤 2초까지만 앞으로 민다(maxExtrapolationMs) — 지연이 그보다 길면 차량이 늦게 따라오다 멈춰 보인다.
// D만큼 늦게 보여 주면 그 시점까지의 관측은 이미 다 와 있어 미는 거리가 짧아지고(다음 관측까지), 멈춤 · 튐 없이 정확하게 움직인다.
// D는 실제 도착 지연(서버 시각 − 발생 시각)의 최근 분위수 + 여유로 자동으로 정하고, 화면 시각이 뒤로 가지 않게 천천히만 바꾼다.
// 순수 모듈(시계를 받지 않고 시각을 인자로 받는다). 런타임 import 없음.
import type { PositionEvent } from './normalize.ts'

export interface DisplayDelayConfig {
  /** off: 지연 없이 바로(지금까지 동작) · auto: 도착 지연으로 자동 · fixed: fixedMs 고정 */
  mode: 'off' | 'auto' | 'fixed'
  fixedMs: number
  /** auto의 하한 · 상한(ms). 상한이 넘는 지연은 상한까지만 늦추고 나머지는 계산기가 민다 */
  minMs: number
  maxMs: number
  /** auto: 이 분위수의 도착 지연을 덮는다(0 ~ 1) */
  quantile: number
  /** auto: 분위수에 더하는 여유(ms) — Delta 묶음(200ms)과 흔들림 */
  marginMs: number
  /** auto: 최근 이만큼(ms)의 도착 지연만 본다(1초 칸 단위) */
  windowMs: number
  /** auto: 지연 분포를 세는 칸 폭(ms) — 분위수의 해상도 */
  binMs: number
  /** auto: 목표를 다시 계산하는 간격(ms) */
  updateMs: number
  /** D를 바꾸는 속도 상한(실제 시간 1초당 바꾸는 ms의 비율). 0.1이면 화면 시각이 0.9 ~ 1.1배 속도로만 흘러 뒤로 가지 않는다 */
  slewPerSec: number
  /**
   * auto: 지연 표본으로 쓰는 이벤트 — 그 차량이 받은 가장 새로운 발생 시각보다 이만큼(ms) 넘게 이른 이벤트는 빼고 계산기에만 넣는다.
   * 에이전트 재전송처럼 서버 중복 기억 밖의 옛 줄은 지금 수집 지연이 아니다. 파일 사이 정상 순서 바뀜(수집 묶음 1초 안)은 넣는다
   */
  reorderToleranceMs: number
  /**
   * auto: 첫 표본이 오기 전.
   * snapshot = 첫 Snapshot의 차량별 (서버 시각 − 마지막 발생 시각)로 임시 추정(seed)을 바로 정하고, 그것도 없으면 hold처럼.
   * hold = 첫 추정까지 위치를 내지 않음(최대 startupHoldMs — 그 뒤에도 추정이 없으면 D = maxMs로 보여 줌. 수집이 멈춰도 마지막 위치는 보이게).
   * default = startupDefaultMs로 시작 · min = 하한(minMs)으로 시작
   */
  startup: 'snapshot' | 'hold' | 'default' | 'min'
  startupDefaultMs: number
  startupHoldMs: number
}

export const DEFAULT_DISPLAY_DELAY: Readonly<DisplayDelayConfig> = {
  mode: 'off',
  fixedMs: 3000,
  minMs: 0,
  maxMs: 5000,
  quantile: 0.95,
  marginMs: 250,
  windowMs: 30_000,
  binMs: 50,
  updateMs: 1000,
  slewPerSec: 0.1,
  reorderToleranceMs: 2000,
  startup: 'snapshot',
  startupDefaultMs: 1500,
  startupHoldMs: 1000,
}

export function checkDisplayDelayConfig(c: DisplayDelayConfig): DisplayDelayConfig {
  if (c.mode !== 'off' && c.mode !== 'auto' && c.mode !== 'fixed') throw new RangeError(`DisplayDelayConfig.mode: ${String(c.mode)}`)
  if (!['snapshot', 'hold', 'default', 'min'].includes(c.startup)) throw new RangeError(`DisplayDelayConfig.startup: ${String(c.startup)}`)
  for (const [k, v] of Object.entries(c)) {
    if (k === 'mode' || k === 'startup') continue
    if (!Number.isFinite(v) || (v as number) < 0) throw new RangeError(`DisplayDelayConfig.${k}는 0 이상의 수여야 합니다: ${v}`)
  }
  if (c.quantile > 1) throw new RangeError(`DisplayDelayConfig.quantile은 0 ~ 1이어야 합니다: ${c.quantile}`)
  if (c.slewPerSec >= 1) throw new RangeError(`DisplayDelayConfig.slewPerSec은 1보다 작아야 합니다(화면 시각이 뒤로 가지 않게): ${c.slewPerSec}`)
  if (c.minMs > c.maxMs) throw new RangeError('DisplayDelayConfig.minMs가 maxMs보다 큽니다')
  return c
}

const SLOT_MS = 1000

/**
 * 표시 지연 D 추정. observe(받은 시각, 도착 지연) → delayAt(지금).
 * 도착 지연은 1초 칸마다 binMs 폭 히스토그램으로 센다 — 초당 이벤트가 몇 만 건이어도 메모리 · 계산이 일정하고, 창(windowMs) 전체를 본다.
 */
export class DisplayDelay {
  readonly config: DisplayDelayConfig
  private readonly slots: { start: number; bins: Uint32Array; n: number }[] = []
  private readonly nBins: number
  private target = Number.NaN
  private current = Number.NaN
  private lastUpdate = -Infinity
  private lastNow = Number.NaN
  private jumped = false
  private nObserved = 0
  /** Snapshot으로 임시 추정을 정했고, 아직 실제 표본으로 목표를 계산하지 않았다 */
  private seeded = false

  constructor(config: Partial<DisplayDelayConfig> = {}) {
    this.config = checkDisplayDelayConfig({ ...DEFAULT_DISPLAY_DELAY, ...config })
    this.nBins = Math.max(1, Math.ceil((2 * this.config.maxMs) / Math.max(1, this.config.binMs)) + 1)
  }

  get enabled(): boolean {
    return this.config.mode !== 'off'
  }

  /** 지금까지 받은 지연 표본 수(확인 · 시험용) */
  get observedCount(): number {
    return this.nObserved
  }

  /** 도착 지연 표본 하나(받은 시각 now, 지연 lagMs = 서버 시각 − 발생 시각). 음수(시계 차이)는 0, 아주 큰 값은 마지막 칸으로 */
  observe(now: number, lagMs: number): void {
    if (this.config.mode !== 'auto' || !Number.isFinite(lagMs) || !Number.isFinite(now)) return
    this.nObserved++
    const start = Math.floor(now / SLOT_MS) * SLOT_MS
    let slot = this.slots[this.slots.length - 1]
    if (!slot || slot.start !== start) {
      slot = { start, bins: new Uint32Array(this.nBins), n: 0 }
      this.slots.push(slot)
      const keep = Math.ceil(this.config.windowMs / SLOT_MS) + 1
      while (this.slots.length > keep) this.slots.shift()
    }
    const bin = Math.min(this.nBins - 1, Math.floor(Math.max(0, lagMs) / Math.max(1, this.config.binMs)))
    slot.bins[bin]++
    slot.n++
  }

  /** 지금 목표(분위수 + 여유, 상 · 하한 적용). 표본이 없으면 NaN */
  get targetMs(): number {
    return this.target
  }

  /**
   * 처음 목표가 정해져 D가 한 번에 바뀌었는가(읽으면 지운다). 수신 모듈은 이때 화면 시각을 새 D에 맞춰 다시 잡는다 —
   * 그러지 않으면 '뒤로 가지 않음' 규칙 때문에 D만큼 화면이 멈춘다
   */
  consumeJump(): boolean {
    const j = this.jumped
    this.jumped = false
    return j
  }

  /**
   * 첫 Snapshot의 차량별 (서버 시각 − 마지막 발생 시각)로 임시 추정을 정한다(첫 목표 전에 한 번). 분포(히스토그램)에는 넣지 않는다 —
   * '마지막 발생 뒤 지난 시간'이 섞여 실제 지연보다 크게 나오기 쉬우므로, 실제 표본으로 첫 목표가 나오면 그 값으로 바꾼다(더 작으면 바로)
   */
  seed(now: number, lags: number[]): void {
    const c = this.config
    if (c.mode !== 'auto' || this.ready) return
    const xs = lags.filter((x) => Number.isFinite(x) && x >= 0 && x <= c.maxMs).sort((a, b) => a - b)
    if (!xs.length) return
    // 분포 쪽(computeTarget)과 같은 순위 규칙: ceil(분위수 × 개수)번째
    const q = xs[Math.min(xs.length - 1, Math.max(0, Math.ceil(c.quantile * xs.length) - 1))]
    this.target = this.current = Math.min(c.maxMs, Math.max(c.minMs, q + c.marginMs))
    this.jumped = true
    this.seeded = true
    this.lastUpdate = now
    this.lastNow = now
  }

  /** 첫 목표가 정해졌는가(auto). off · fixed는 늘 true */
  get ready(): boolean {
    return this.config.mode !== 'auto' || Number.isFinite(this.target)
  }

  /** 지금 쓰는 D(ms). off면 0, 첫 목표 전에는 startup에 따라(default면 startupDefaultMs, min이면 하한, snapshot · hold면 상한) */
  delayAt(now: number): number {
    const c = this.config
    if (c.mode === 'off') return 0
    if (c.mode === 'fixed') return c.fixedMs
    // 첫 목표가 정해지기 전에는 표본이 오는 대로 바로 계산한다(updateMs를 기다리지 않음). 임시 추정 뒤 첫 실제 계산은 표본을 updateMs 동안 모은 뒤
    // (Snapshot 직후 한꺼번에 들어온 Delta 한 묶음으로 정하지 않게)
    if (!Number.isFinite(this.target) || now - this.lastUpdate >= c.updateMs) {
      const t = this.computeTarget(now)
      if (Number.isFinite(t)) {
        this.lastUpdate = now
        // 임시 추정 뒤 첫 실제 목표: 더 작으면(화면 시각이 앞으로 가는 쪽) 바로 바꾼다. 더 크면 평소처럼 천천히
        if (this.seeded && t < this.current) {
          this.current = t
          this.jumped = true
        }
        this.seeded = false
        this.target = t
      } else if (!this.seeded) this.lastUpdate = now
    }
    if (!Number.isFinite(this.target)) {
      // 첫 목표 전: default는 기본값, min은 하한, snapshot · hold는 상한(보류가 끝난 뒤 보여 주는 값 — 이미 확정된 과거 시점)
      if (c.startup === 'default') return Math.min(c.maxMs, Math.max(c.minMs, c.startupDefaultMs))
      if (c.startup === 'min') return c.minMs
      return c.maxMs
    }
    if (!Number.isFinite(this.current)) {
      this.current = this.target // 처음 정할 때는 바로(수신 모듈이 화면 시각을 다시 잡는다)
      this.jumped = true
    } else if (Number.isFinite(this.lastNow) && now > this.lastNow) {
      const step = c.slewPerSec * (now - this.lastNow)
      const d = this.target - this.current
      this.current += Math.max(-step, Math.min(step, d))
    }
    if (!Number.isFinite(this.lastNow) || now > this.lastNow) this.lastNow = now
    return this.current
  }

  /** 최근 windowMs 안 도착 지연의 분위수(칸 위쪽 끝) + 여유(상 · 하한 적용) */
  private computeTarget(now: number): number {
    const c = this.config
    const from = now - c.windowMs
    let total = 0
    for (const s of this.slots) if (s.start + SLOT_MS > from) total += s.n
    if (total === 0) return Number.NaN
    const rank = Math.ceil(c.quantile * total)
    let seen = 0
    for (let b = 0; b < this.nBins; b++) {
      for (const s of this.slots) if (s.start + SLOT_MS > from) seen += s.bins[b]
      if (seen >= rank) return Math.min(c.maxMs, Math.max(c.minMs, (b + 1) * c.binMs + c.marginMs))
    }
    return c.maxMs
  }
}

/** 발생 시각순 대기열(최소 힙). 같은 시각이면 넣은 순서 — 차량 안 순서가 받은 순서대로 유지된다 */
export class EventDelayQueue {
  private readonly heap: { e: PositionEvent; n: number }[] = []
  private seq = 0

  get size(): number {
    return this.heap.length
  }

  push(e: PositionEvent): void {
    const h = this.heap
    h.push({ e, n: this.seq++ })
    let i = h.length - 1
    while (i > 0) {
      const p = (i - 1) >> 1
      if (!less(h[i], h[p])) break
      // 구조 분해 교환([a, b] = [b, a])은 교환마다 배열을 만든다 — 이벤트가 많으면 이 비용이 크다
      const tmp = h[i]
      h[i] = h[p]
      h[p] = tmp
      i = p
    }
  }

  /** 발생 시각이 t 이하인 것을 시각순으로 꺼낸다 */
  drainUntil(t: number, fn: (e: PositionEvent) => void): void {
    const h = this.heap
    while (h.length && h[0].e.t <= t) {
      const top = h[0]
      const last = h.pop()!
      if (h.length) {
        h[0] = last
        let i = 0
        for (;;) {
          const l = 2 * i + 1
          const r = l + 1
          let m = i
          if (l < h.length && less(h[l], h[m])) m = l
          if (r < h.length && less(h[r], h[m])) m = r
          if (m === i) break
          const tmp = h[i]
          h[i] = h[m]
          h[m] = tmp
          i = m
        }
      }
      fn(top.e)
    }
  }

  clear(): void {
    this.heap.length = 0
  }
}

const less = (a: { e: PositionEvent; n: number }, b: { e: PositionEvent; n: number }) => a.e.t < b.e.t || (a.e.t === b.e.t && a.n < b.n)
