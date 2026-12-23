// DSH-514 실시간 위치 — 서버 이벤트 축소 참고 구현(시험 전용 · 운영 코드에서 쓰지 않음, 서버 API 없음). F4 실험용.
// 한 차량의 '변환된 계약 이벤트'(toWireEvents(d3: false) 결과)를 서버가 받은 순서대로 넣으면
// D3 걸러내기 → 축소 정책 → 차량별 seq(보낸 것만 1부터 빈틈 없이)를 거쳐 보낼 이벤트를 돌려준다.
// 축소 정책을 모두 끄면(NO_REDUCTION) 결과는 toWireEvents(d3: true)와 같다(F1 변환 기준선 — check-live-reduction.ts가 확인).
import { DEFAULT_LIVE_CONFIG } from '../../src/map/position/live.ts'
import type { LiveWireEvent } from '../../src/map/position/liveContract.ts'

/** 반복 대기(pass-wait): 전부 / 대기 구간 첫 건만 / 구간이 열려 있는 동안 everyMs마다 1건 */
export type WaitPolicy = { kind: 'all' } | { kind: 'first' } | { kind: 'every'; everyMs: number }
/** 상태 송신: 전부 / 바뀔 때만(+ keepaliveMs마다 다시) / 최소 간격 */
export type StatusPolicy = { kind: 'all' } | { kind: 'change'; keepaliveMs: number } | { kind: 'min-interval'; ms: number }
/** 위치와 무관한 줄(heard): 전부 / 마지막으로 보낸 이벤트(종류 무관) 뒤 ms가 지났을 때만 */
export type HeardPolicy = { kind: 'all' } | { kind: 'aggregate'; ms: number }
/** 주행 명령: 전부 / 같은 (출발, 도착)이 windowMs 안에 다시 오면 버림 / 차량이 출발 노드를 떠날 때까지 같은 명령 버림(D1 기준) */
export type GoPolicy = { kind: 'all' } | { kind: 'window'; windowMs: number } | { kind: 'until-departed' }

export interface ReductionPolicy {
  wait: WaitPolicy
  status: StatusPolicy
  heard: HeardPolicy
  go: GoPolicy
  /**
   * 축소로 보내지 않은 이벤트는 무수신 판단 근거로만 남는다: 그 차량에 마지막으로 보낸 이벤트 뒤 이만큼 지났으면 heard로 바꿔 보낸다.
   * (heard 정책이 aggregate면 그 간격을 쓴다)
   */
  livenessMs: number
}

export const NO_REDUCTION: ReductionPolicy = { wait: { kind: 'all' }, status: { kind: 'all' }, heard: { kind: 'all' }, go: { kind: 'all' }, livenessMs: 2000 }

/** 상태 송신 '바뀔 때만'에서 같은 속도로 보는 폭(mm/s) — 개발 로더(dev/simLogs.ts VEL_STEP)와 같은 기준 */
export const STATUS_VEL_STEP = 200

export type OfferResult =
  | { action: 'send'; event: LiveWireEvent; reason?: 'liveness' }
  | { action: 'drop'; reason: 'd3' | 'suppressed' | 'heard-aggregated' }

export interface ReducerStats {
  offered: Record<string, number>
  sent: Record<string, number>
  /** 축소로 내용을 보내지 않은 수(종류별) — 그중 일부는 heard로 바뀌어 나감(livenessHeard) */
  suppressed: Record<string, number>
  livenessHeard: number
  d3Dropped: number
}

const inc = (o: Record<string, number>, k: string) => {
  o[k] = (o[k] ?? 0) + 1
}

const toHeard = (e: LiveWireEvent): LiveWireEvent => ({ eventId: e.eventId, deviceId: e.deviceId, seq: e.seq, eventTime: e.eventTime, source: e.source, kind: 'heard' })

/** 링크 길이(mm) — 없으면 null. D1 '떠남' 판정에 쓴다 */
export type LinkLength = (from: number, to: number) => number | null

/**
 * 서버의 차량 하나 몫 상태. 받은 순서대로 offer()를 부른다.
 * 서버 상태(대기 구간 · 떠남 · D3)는 보내지 않은 이벤트까지 모두 보고 갱신한다 — 서버는 원본을 다 받는다.
 */
export class VehicleReducer {
  readonly stats: ReducerStats = { offered: {}, sent: {}, suppressed: {}, livenessHeard: 0, d3Dropped: 0 }
  private seq: number
  /** 마지막으로 보낸 이벤트의 발생 시각(종류 무관) */
  private lastSentT = -Infinity
  private readonly policy: ReductionPolicy
  private readonly linkLength: LinkLength
  // D3: 노드별 마지막 허가 시각
  private readonly okAt = new Map<number, number>()
  // 대기 구간: 열린 노드와 마지막으로 보낸 대기 시각
  // resend: 늦게 온 다른 노드의 옛 대기를 그대로 보냈으면, 계산기가 그 대기로 덮어썼을 수 있다 → 열린 구간의 다음 대기를 한 번 다시 보낸다
  private wait: { node: number; lastSentT: number; resend: boolean } | null = null
  // 상태 송신: 마지막으로 보낸 것(원본 종류별)
  private readonly lastStatus = new Map<string, { key: string; t: number }>()
  // 노드별 마지막으로 닿거나 지난 시각 — 그보다 이른 대기는 이미 지난 노드의 늦게 온 기록(계산기 late와 같은 뜻)
  private readonly reachedAt = new Map<number, number>()
  // 주행 명령: 출발 노드 → 마지막으로 보낸 (도착, 시각). 1초 창 · 떠날 때까지 모두 이 기록을 쓴다
  private readonly lastGo = new Map<number, { to: number; t: number }>()

  constructor(policy: ReductionPolicy, linkLength: LinkLength, firstSeq = 1) {
    this.policy = policy
    this.linkLength = linkLength
    this.seq = firstSeq - 1
  }

  /** 지금까지 보낸 마지막 seq(없으면 firstSeq − 1) */
  get lastSeq(): number {
    return this.seq
  }

  offer(e: LiveWireEvent): OfferResult {
    inc(this.stats.offered, e.kind)
    const t = e.eventTime
    // 1. D3(v0.3 초안): 같은 노드 허가보다 이르거나 같은 시각의 대기는 보내지 않는다 — toWire.ts와 같은 규칙
    if (e.kind === 'pass-wait') {
      const ok = this.okAt.get(e.node)
      if (ok !== undefined && t <= ok) {
        this.stats.d3Dropped++
        return { action: 'drop', reason: 'd3' }
      }
    }
    if (e.kind === 'pass-ok') this.okAt.set(e.node, t)
    else if (e.kind === 'through') this.okAt.delete(e.toNode)
    else if (e.kind === 'arrival' || e.kind === 'at-node') this.okAt.delete(e.node)
    else if (e.kind === 'status') this.okAt.delete(e.curNode)

    // 2. 축소 판단(서버 상태 갱신 포함)
    const keep = this.decide(e)
    if (e.kind === 'heard') {
      const h = this.policy.heard
      if (h.kind === 'aggregate' && t - this.lastSentT < h.ms) return { action: 'drop', reason: 'heard-aggregated' }
      return this.send(e)
    }
    if (keep) return this.send(e)
    inc(this.stats.suppressed, e.kind)
    // 3. 보내지 않은 이벤트 → 무수신 판단용 heard(간격 제한)
    const gap = this.policy.heard.kind === 'aggregate' ? this.policy.heard.ms : this.policy.livenessMs
    if (t - this.lastSentT >= gap) {
      this.stats.livenessHeard++
      return this.send(toHeard(e), 'liveness')
    }
    return { action: 'drop', reason: 'suppressed' }
  }

  private send(e: LiveWireEvent, reason?: 'liveness'): OfferResult {
    const out = { ...e, seq: ++this.seq } as LiveWireEvent
    if (t(out) > this.lastSentT) this.lastSentT = t(out)
    inc(this.stats.sent, out.kind)
    return reason ? { action: 'send', event: out, reason } : { action: 'send', event: out }
  }

  /** 이 이벤트를 내용 그대로 보낼지. 서버 상태(대기 구간 · 떠남)는 보내든 말든 갱신한다 */
  private decide(e: LiveWireEvent): boolean {
    const p = this.policy
    switch (e.kind) {
      case 'pass-wait': {
        const w = this.wait
        const reached = this.reachedAt.get(e.node)
        // 이미 닿거나 지난 노드의 더 이른 대기(순서 바뀜): 구간을 열지 않고 그대로 보낸다.
        // 계산기는 기준 자리가 그 노드 근처일 때만 late로 버리고, 아니면 이 대기로 덮어쓴다 → 열린 구간의 다음 대기를 다시 보내 바로잡게 한다
        if (reached !== undefined && e.eventTime < reached && (!w || w.node !== e.node)) {
          if (w) w.resend = true
          return true
        }
        if (!w || w.node !== e.node) {
          // 새 대기 구간(다른 노드의 대기는 앞 구간을 덮는다 — 계산기와 같음)
          this.wait = { node: e.node, lastSentT: e.eventTime, resend: false }
          return true
        }
        if (p.wait.kind === 'all') return true
        if (w.resend) {
          w.resend = false
          w.lastSentT = e.eventTime
          return true
        }
        if (p.wait.kind === 'every' && e.eventTime - w.lastSentT >= p.wait.everyMs) {
          w.lastSentT = e.eventTime
          return true
        }
        return false
      }
      case 'pass-ok':
        this.closeWait(e.node)
        return true
      case 'through':
        this.reach(e.toNode, e.eventTime)
        this.reach(e.fromNode, e.eventTime)
        this.departed(e.fromNode)
        return true
      case 'arrival':
      case 'at-node':
        this.reach(e.node, e.eventTime)
        return true
      case 'status': {
        // cur = 마지막으로 지난 노드 → 그 노드에 닿았다(계산기 reached와 같은 뜻)
        this.reach(e.curNode, e.eventTime)
        if (this.leavesOnLink(e)) this.departed(e.curNode)
        return this.keepStatus(e)
      }
      case 'go': {
        const g = p.go
        if (g.kind === 'all') return true
        const prev = this.lastGo.get(e.fromNode)
        // 같은 출발 노드의 '같은 도착' 명령만 버린다. 도착이 바뀐 명령은 보내고 그 출발 노드의 기록을 새로 쓴다(A→B, A→C, A→B에서 마지막 B를 버리지 않게)
        if (prev && prev.to === e.toNode && e.eventTime >= prev.t) {
          const age = e.eventTime - prev.t
          // 떠날 때까지 정책: 계산기는 '쓰는 시점'에 받은 지 5분 안의 명령만 쓴다 → 만료 전에 여유를 두고 사본을 다시 보낸다
          if (g.kind === 'window' ? age <= g.windowMs : age < GO_VALID_MS - GO_RESEND_MARGIN_MS) return false
        }
        this.lastGo.delete(e.fromNode)
        this.lastGo.set(e.fromNode, { to: e.toNode, t: e.eventTime })
        // 계산기는 출발 노드 8개까지만 명령을 든다 — 서버도 같은 상한으로 오래된 것부터 잊어, 계산기가 잊은 명령을 버리지 않게
        if (this.lastGo.size > GO_KEEP) this.lastGo.delete(this.lastGo.keys().next().value as number)
        return true
      }
      default:
        return true
    }
  }

  /** 노드 n에 닿거나 지남: 그 노드의 대기 구간을 닫고 시각을 기억한다 */
  private reach(node: number, t: number) {
    if (this.wait && this.wait.node === node) this.wait = null
    const prev = this.reachedAt.get(node)
    if (prev === undefined || t > prev) this.reachedAt.set(node, t)
  }

  /** 차량이 노드를 떠남(D1): '떠날 때까지' 정책의 같은 명령 기억을 지운다(1초 창 정책은 시각으로만 판단) */
  private departed(node: number) {
    if (this.policy.go.kind === 'until-departed') this.lastGo.delete(node)
  }

  private closeWait(node: number) {
    if (this.wait && this.wait.node === node) this.wait = null
  }

  /** D1 '떠남': 상태 송신이 cur에서 나가는 링크 위(next ≠ cur, 0 ≤ remain ≤ 링크 길이) */
  private leavesOnLink(e: LiveWireEvent & { kind: 'status' }): boolean {
    if (e.nextNode === null || e.nextNode === e.curNode || e.remainMm === null) return false
    const len = this.linkLength(e.curNode, e.nextNode)
    return len !== null && e.remainMm >= 0 && e.remainMm <= len
  }

  private keepStatus(e: LiveWireEvent & { kind: 'status' }): boolean {
    const p = this.policy.status
    if (p.kind === 'all') return true
    const prev = this.lastStatus.get(e.source)
    const v = e.speedMmS
    const key = p.kind === 'change' ? `${e.curNode}|${e.nextNode}|${e.destNode}|${v === null ? 'n' : v > 0 ? Math.round(v / STATUS_VEL_STEP) : 's'}` : ''
    const window = p.kind === 'change' ? p.keepaliveMs : p.ms
    // 더 이른 시각의 송신(순서 바뀜)은 줄이지 않는다 — 개발 로더와 같음
    if (prev && prev.key === key && e.eventTime >= prev.t && e.eventTime - prev.t < window) return false
    this.lastStatus.set(e.source, { key, t: e.eventTime })
    return true
  }
}

const t = (e: LiveWireEvent) => e.eventTime
/** 계산기(position/live.ts)의 명령 유효 기간(DEFAULT_LIVE_CONFIG.commandValidMs)과 출발 노드 상한(GO_KEEP) — 같은 값이어야 한다 */
const GO_VALID_MS = DEFAULT_LIVE_CONFIG.commandValidMs
const GO_KEEP = 8
/** 명령 유효 기간이 끝나기 이만큼 전부터 같은 명령 사본을 다시 보낸다 */
const GO_RESEND_MARGIN_MS = 60_000

/** 정책 이름(보고용) */
export function describePolicy(p: ReductionPolicy): string {
  const w = p.wait.kind === 'all' ? 'W0' : p.wait.kind === 'first' ? 'W1' : `W2(${p.wait.everyMs})`
  const s = p.status.kind === 'all' ? 'S0' : p.status.kind === 'change' ? `S-change(${p.status.keepaliveMs})` : `S-min(${p.status.ms})`
  const h = p.heard.kind === 'all' ? 'H0' : `H1(${p.heard.ms})`
  const g = p.go.kind === 'all' ? 'G0' : p.go.kind === 'window' ? `G1(${p.go.windowMs})` : 'G2'
  return `${w} ${s} ${h} ${g}`
}
