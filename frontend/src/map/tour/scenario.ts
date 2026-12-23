// DSH-531 3D 견학 모드: 시나리오 JSON(정해 둔 이재 순서)을 재생하는 TransferSource. 순수 모듈(Node 시험 가능).
// 위치는 그대로 실시간(또는 가짜) 출처를 쓰고, 이재만 시나리오대로 그린다. 나중에 우리 시나리오를 파일로 가져오기 쉽게 모양을 고정해 둔다.
//
//   {
//     "schemaVersion": 1, "kind": "oht-tour-scenario", "loop": true,
//     "events": [ { "at": 0, "vehicle": "OHT-0001", "kind": "UNLOADING", "port": "포트 id(선택)", "hoistSec": 3 } ]
//   }
// at = 재생 시작부터 초, kind = UNLOADING(포트에서 집기) · LOADING(포트에 놓기) — OHT 기준 이름(transfer.ts),
// port 를 주면 엔진이 가장 가까운 포트 대신 그 포트를 쓴다, hoistSec 은 호이스트 한 번 움직임 시간(없으면 차량별 2.5~4.5초).
import { snapshotAt, stepsTotal, transferSteps, type TransferKind, type TransferSnapshot, type TransferSource } from './transfer.ts'

export interface ScenarioEvent {
  at: number
  vehicle: string
  kind: TransferKind
  port?: string
  hoistSec?: number
}

export interface TourScenario {
  schemaVersion: 1
  kind: 'oht-tour-scenario'
  loop: boolean
  events: ScenarioEvent[]
}

export class ScenarioError extends Error {}

/** 시나리오 JSON 모양 확인(이벤트는 at 순으로 정렬). 맞지 않으면 ScenarioError(몇 번째 이벤트인지 포함) */
export function parseScenario(value: unknown): TourScenario {
  const v = value as { schemaVersion?: unknown; kind?: unknown; loop?: unknown; events?: unknown } | null
  if (!v || v.kind !== 'oht-tour-scenario' || v.schemaVersion !== 1 || !Array.isArray(v.events)) {
    throw new ScenarioError('시나리오 형식이 다릅니다(kind oht-tour-scenario · schemaVersion 1 · events)')
  }
  const events = (v.events as Partial<ScenarioEvent>[]).map((e, i) => {
    const ok =
      !!e &&
      typeof e.at === 'number' &&
      Number.isFinite(e.at) &&
      e.at >= 0 &&
      typeof e.vehicle === 'string' &&
      e.vehicle.length > 0 &&
      (e.kind === 'LOADING' || e.kind === 'UNLOADING') &&
      (e.port === undefined || typeof e.port === 'string') &&
      (e.hoistSec === undefined || (typeof e.hoistSec === 'number' && e.hoistSec > 0 && e.hoistSec <= 60))
    if (!ok) throw new ScenarioError(`시나리오 이벤트 ${i} 형식이 다릅니다(at · vehicle · kind · port · hoistSec)`)
    const ev: ScenarioEvent = { at: e.at!, vehicle: e.vehicle!, kind: e.kind! }
    if (e.port !== undefined) ev.port = e.port
    if (e.hoistSec !== undefined) ev.hoistSec = e.hoistSec
    return ev
  })
  events.sort((a, b) => a.at - b.at)
  return { schemaVersion: 1, kind: 'oht-tour-scenario', loop: v.loop === true, events }
}

interface Plan {
  e: ScenarioEvent
  steps: ReturnType<typeof transferSteps>
  total: number
}

/** 시나리오 재생 어댑터. start(ms, performance.now 기준)부터 at 초에 이재를 시작한다. loop 면 한 바퀴(마지막 이재 끝 + 1초)마다 처음부터 */
export class ScenarioTransfers implements TransferSource {
  private readonly plans: Plan[]
  private readonly period: number
  private readonly scenario: TourScenario
  private readonly start: number
  private readonly clockNow: () => number

  constructor(scenario: TourScenario, start: number, clockNow: () => number = () => performance.now()) {
    this.scenario = scenario
    this.start = start
    this.clockNow = clockNow
    this.plans = scenario.events.map((e) => {
      const base = transferSteps(e.kind, e.vehicle)
      const steps = e.hoistSec ? base.map((s) => (s.phase === 'hoist-down' || s.phase === 'hoist-up' ? { ...s, dur: e.hoistSec! } : s)) : base
      return { e, steps, total: stepsTotal(steps) }
    })
    this.period = this.plans.reduce((m, p) => Math.max(m, p.e.at + p.total), 0) + 1
  }

  /** 재생 시각(초) */
  private clock(now: number): number {
    const t = (now - this.start) / 1000
    return this.scenario.loop ? ((t % this.period) + this.period) % this.period : t
  }

  /** 지금 이 차량에 걸린 이재(같은 차량 이벤트가 겹치면 나중 것) */
  private current(id: string, t: number): Plan | null {
    let hit: Plan | null = null
    for (const p of this.plans) if (p.e.vehicle === id && t >= p.e.at && t < p.e.at + p.total) hit = p
    return hit
  }

  at(id: string, now: number): TransferSnapshot | null {
    const t = this.clock(now)
    const p = this.current(id, t)
    if (!p) return null
    const snap = snapshotAt(p.e.kind, p.steps, t - p.e.at)
    if (p.e.port) snap.portId = p.e.port
    return snap
  }

  /** 이 차량의 끝난 이재 중 마지막이 UNLOADING(집기)이면 싣고 있음(이번 바퀴 기준) */
  carrying(id: string): boolean {
    const t = this.clock(this.clockNow())
    let last: TransferKind | null = null
    for (const p of this.plans) if (p.e.vehicle === id && p.e.at + p.total <= t) last = p.e.kind
    return last === 'UNLOADING'
  }

  get active(): number {
    const t = this.clock(this.clockNow())
    let n = 0
    for (const p of this.plans) if (t >= p.e.at && t < p.e.at + p.total) n++
    return n
  }

  mainState(id: string): string | null {
    const p = this.current(id, this.clock(this.clockNow()))
    return p ? p.e.kind : null
  }
}
