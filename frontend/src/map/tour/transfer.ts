// DSH-531 3D 견학 모드: OHT 이재(FOUP 집기 · 놓기) 진행 상태를 그림과 떼어 둔 어댑터 층. 순수 모듈(three.js · DOM 없음, Node 시험 가능).
//
// 엔진(tourEngine.ts)은 차량마다 TransferSnapshot(슬라이드 · 호이스트 진행 비율, 낙하 방지 열림, FOUP 가 어디 있는지)만 읽어 그린다.
// 스냅숏을 만드는 쪽(TransferSource)을 바꿔 끼우면 된다:
//   - MainStateTransfers(지금): 장비 상태 API 의 MAIN 상태(LOADING · UNLOADING, 5초 주기)만 보고 아래 단계표대로 시간을 흘린다.
//   - (다음) 로그 어댑터: 실시간 스트림에 TRF/LIFT_ORDER(port_id · mark_kind · hoist/slide 목표) · TRF/LIFT_SAMPLE(lift_pos ·
//     shift_pos, 0.2초) · TRF/CLAW · SEQ/PUT_JOB · UNLOADING 이 실리면 그 값을 그대로 비율 · 미터로 넘긴다 — 엔진은 그대로.
//
// 단계 이름은 OHT 기준 — UNLOADING = 장비에서 꺼냄(빈 차가 포트의 FOUP 를 집음), LOADING = 장비에 넣음(실은 FOUP 를 포트에 놓음).
// 옆 거리가 0 이면 슬라이드 시간 동안 멈춰 있는 것처럼 보인다. 차량이 이재하는 동안은 멈춰 있고, 다 올린 뒤 움직인다.

export type TransferKind = 'LOADING' | 'UNLOADING'

export type TransferPhase =
  | 'antidrop-unlock'
  | 'station-check'
  | 'slide-out'
  | 'hoist-down'
  | 'grip'
  | 'hoist-up'
  | 'slide-home'
  | 'antidrop-lock'
  | 'done'

/** 엔진이 그리는 한 차량의 이재 상태(한 시각) */
export interface TransferSnapshot {
  kind: TransferKind
  phase: TransferPhase
  /** 슬라이드 진행 0(집 자리) ~ 1(목표 옆 거리). 실제 거리는 엔진이 포트 자리로 정한다 */
  slide: number
  /** 호이스트 진행 0(다 올림) ~ 1(포트에 닿음) */
  hoist: number
  /** 낙하 방지 판 0 닫힘(잠금) ~ 1 열림 */
  antidrop: number
  /** FOUP 가 그리퍼에 있으면 'vehicle', 포트에 있으면 'port'(집기 전 · 놓은 뒤) */
  foup: 'vehicle' | 'port'
  /** 집기 · 놓기가 지났는지(포트의 FOUP 넣고 빼기 시점) */
  handed: boolean
  /** 이 포트에서 이재(시나리오 · 로그가 알려 줄 때). 없으면 엔진이 차량 자리에서 가장 가까운 포트를 쓴다 */
  portId?: string
  /** 화면이 미리 시작했고 아직 MAIN 상태로 확인 안 됨(이때는 차량을 붙잡지 않는다) */
  tentative?: boolean
}

/** 스냅숏을 내주는 쪽 — 엔진은 이것만 안다 */
export interface TransferSource {
  /** 이 차량의 지금 이재 상태. 이재 중이 아니면 null(그때는 carrying 으로 FOUP 를 실었는지만 본다) */
  at(id: string, now: number): TransferSnapshot | null
  /** 이 차량이 FOUP 를 싣고 있는지(이재 중이 아닐 때) */
  carrying(id: string): boolean
  /** 이재 중인 차량 수(화면 표시용) */
  readonly active: number
  /** 차량이 정거장에 막 섰을 때 이재를 미리 시작(장비 상태 API 를 기다리지 않게). 확인이 안 오면 곧 지운다 */
  guessStart?(id: string, kind: TransferKind, now: number): void
  /** 미리 시작한 이재를 지운다(차가 정거장을 떠남 — 줄 서다 잠깐 선 것) */
  cancelGuess?(id: string, now: number): void
  /** 탑승 칸 표시용 MAIN 상태(모르면 null) */
  mainState(id: string): string | null
}

interface Step {
  phase: TransferPhase
  /** 초 */
  dur: number
}

const SHORT = { antidrop: 0.4, station: 0.3, slide: 0.9, grip: 0.6 }

/** 0~1 사이 고른 값(같은 ID 는 같은 값) */
export function idFraction(id: string): number {
  let h = 2166136261
  for (let i = 0; i < id.length; i++) h = Math.imul(h ^ id.charCodeAt(i), 16777619)
  return ((h >>> 0) % 10007) / 10007
}

/** 이재 한 번의 단계표 */
export function transferSteps(kind: TransferKind, id: string): Step[] {
  const hoist = 2.5 + 2 * idFraction(id)
  const core: Step[] = [
    { phase: 'station-check', dur: SHORT.station },
    { phase: 'slide-out', dur: SHORT.slide },
    { phase: 'hoist-down', dur: hoist },
    { phase: 'grip', dur: SHORT.grip },
    { phase: 'hoist-up', dur: hoist },
    { phase: 'slide-home', dur: SHORT.slide },
  ]
  return kind === 'LOADING'
    ? [{ phase: 'antidrop-unlock', dur: SHORT.antidrop }, ...core]
    : [...core, { phase: 'antidrop-lock', dur: SHORT.antidrop }]
}

export const stepsTotal = (steps: readonly Step[]) => steps.reduce((a, s) => a + s.dur, 0)

const ease = (t: number) => (t <= 0 ? 0 : t >= 1 ? 1 : t * t * (3 - 2 * t))

/** 단계표에서 시각 t(초)의 상태 */
export function snapshotAt(kind: TransferKind, steps: readonly Step[], t: number): TransferSnapshot {
  let acc = 0
  let phase: TransferPhase = 'done'
  let f = 1
  for (const s of steps) {
    if (t < acc + s.dur) {
      phase = s.phase
      f = s.dur > 0 ? (t - acc) / s.dur : 1
      break
    }
    acc += s.dur
  }
  const order = steps.map((s) => s.phase)
  const reached = (p: TransferPhase) => phase === 'done' || order.indexOf(phase) > order.indexOf(p)
  const slide = phase === 'slide-out' ? ease(f) : phase === 'slide-home' ? 1 - ease(f) : reached('slide-out') && !reached('slide-home') ? 1 : 0
  const hoist = phase === 'hoist-down' ? ease(f) : phase === 'grip' ? 1 : phase === 'hoist-up' ? 1 - ease(f) : 0
  // 낙하 방지: 빈 차(UNLOADING 시작)는 열려 있고 끝에 잠근다, 실은 차(LOADING)는 처음에 푼다
  const antidrop =
    kind === 'LOADING' ? (phase === 'antidrop-unlock' ? ease(f) : 1) : phase === 'antidrop-lock' ? 1 - ease(f) : phase === 'done' ? 0 : 1
  const handed = reached('grip') || (phase === 'grip' && f >= 0.5)
  const foup = kind === 'UNLOADING' ? (handed ? 'vehicle' : 'port') : handed ? 'port' : 'vehicle'
  return { kind, phase, slide, hoist, antidrop, foup, handed }
}

interface Active {
  kind: TransferKind
  start: number
  steps: Step[]
  total: number
  /** MAIN 상태가 이미 바뀜 — 남은 단계를 빨리(3배) 끝낸다 */
  leavingAt: number | null
  /** 화면이 미리 시작한 이재(아직 MAIN 상태로 확인 안 됨) */
  guess: boolean
}

/** 호이스트 로그(실제 위치)를 이 시간(ms) 안에 받았으면 그 값으로 그린다 */
const HOIST_FRESH_MS = 1500
/** 호이스트 로그가 이 시간(ms) 안에 하나라도 왔으면 로그 모드 */
const LOG_MODE_MS = 60_000
/** 그린 호이스트가 로그 값을 따라가는 시간 상수(ms) */
const HOIST_SMOOTH_MS = 150
/** 이 깊이(mm)보다 내려가 있으면 호이스트가 아직 내려가 있는 것 — 로그가 끊겨도 이재를 끝내지 않는다 */
const HOIST_DOWN_MM = 50
/**
 * 내려간 채 로그가 끊겼을 때 마지막 위치를 그려 두는 최대 시간(ms). 집기 실패 → 알람이면 호이스트는 내려간 채 멈추고
 * 다음 위치 로그는 복구 뒤에 온다(짧은 끊김 기준으로 지우면 줄 · 그리퍼 · FOUP 이 사라진다)
 */
const HOIST_HOLD_MS = 300_000

/** 차량별 호이스트 로그 상태 — 목표(LIFT_ORDER)를 받으면 새 이재, 실제 위치(LIFT_SAMPLE)로 내림 · 올림 · 바닥 닿음을 안다 */
interface HoistLog {
  target: number
  act: number
  max: number
  bottom: boolean
  at: number
}

/** 미리 시작한 이재를 이 시간(ms) 안에 MAIN 상태로 확인 못 하면 지운다 — 장비 상태 API 는 5초 주기 + 캐시 2초 */
const GUESS_MS = 9000
/** 이재를 끝낸 뒤 이 시간(ms) 동안은 같은 차를 다시 미리 시작하지 않는다(정거장에 남아 있는 동안) */
const REGUESS_MS = 6000

/**
 * MAIN 상태 어댑터: LOADING · UNLOADING 이 새로 보이면 단계표를 시작하고, 상태가 바뀌면 남은 단계를 3배 빨리 마저 끝낸다.
 * 싣고 있음은 UNLOADING 끝에 켜고 LOADING 끝에 끈다(이 화면이 본 이재로만 안다 — 처음 열면 빈 차).
 */
export class MainStateTransfers implements TransferSource {
  /** 단계 시간 배율(2 = 반) — 시연 생성기 --transfer-speed 와 맞춘다(map3d demo.transferSpeed) */
  private speed = 1
  setSpeed(speed: number) {
    this.speed = Number.isFinite(speed) && speed >= 1 ? speed : 1
  }
  private readonly doneAt = new Map<string, number>()
  private readonly logs = new Map<string, HoistLog>()
  /** 마지막으로 호이스트 로그를 받은 시각 — 최근 LOG_MODE_MS 안이면 이재 그림은 로그로만 그린다(단계표 · 미리 시작 · 5초 조회로 다시 시작 없음) */
  private lastFeedAt = -Infinity
  /** 그린 호이스트 깊이(0 ~ 1) · 마지막 갱신 시각 — 로그(0.1초 간격, 몰려 옴)를 매 프레임 부드럽게 따라간다 */
  private readonly shownHoist = new Map<string, { v: number; t: number }>()

  /**
   * 호이스트 로그 한 건(target = LIFT_ORDER 목표, act = LIFT_SAMPLE 실제 위치, mm). 이재가 로그로 확인되므로 미리 시작한 것도
   * 확인된 것으로 바꾸고, 진행 중이 아니면 새로 시작한다(실었으면 놓기, 비었으면 집기 — MAIN 상태가 오면 그쪽으로 고친다)
   */
  hoist(id: string, act: number | null, target: number | null, now: number) {
    this.lastFeedAt = now
    let h = this.logs.get(id)
    if (target !== null && target > 0) {
      h = { target, act: 0, max: 0, bottom: false, at: now }
      this.logs.set(id, h)
    }
    if (act === null && !h) return
    if (!h || (act !== null && now - h.at > HOIST_FRESH_MS * 4 && !this.running.has(id))) {
      // 명령(목표)을 못 받은 채 실제 위치만 옴(화면을 이재 중간에 열었거나 지난 이재가 오래됨): 목표는 본 것 중 가장 깊은 곳.
      // 진행 중인 이재(내려간 채 멈췄다가 복구)는 목표 · 바닥 닿음을 그대로 이어 간다
      h = { target: 0, act: 0, max: 0, bottom: false, at: now }
      this.logs.set(id, h)
    }
    if (act !== null) {
      // 내려가다 다시 올라오기 시작하면 바닥에 닿은 것(목표를 모를 때)
      if (!h.bottom && h.max > 200 && act < h.max - 30) h.bottom = true
      h.act = act
      h.at = now
      if (act > h.max) h.max = act
      if (h.target > 0 && act >= h.target * 0.95) h.bottom = true
    }
    const a = this.running.get(id)
    if (a) a.guess = false
    else this.begin(id, this.loaded.has(id) ? 'LOADING' : 'UNLOADING', now, false)
  }
  private states: ReadonlyMap<string, string | null | undefined> = new Map()
  /** 차량 → 반송 명령의 포트 이름(알 때만 — 발생기 브리지 · 나중에 로그 어댑터). 있으면 스냅숏 portId 로 넘긴다 */
  private ports: ReadonlyMap<string, string> = new Map()
  private readonly running = new Map<string, Active>()
  private readonly loaded = new Set<string>()

  /** 장비 상태 API(또는 가짜 출처 흉내)의 MAIN 상태 */
  setMainStates(states: ReadonlyMap<string, string | null | undefined>, now: number) {
    this.states = states
    if (now - this.lastFeedAt < LOG_MODE_MS) {
      // 로그 모드: MAIN 상태로는 집기 · 놓기 종류만 바로잡는다(그림을 새로 시작하지 않는다 — 끝난 뒤 다시 내려가던 원인)
      for (const [id, a] of this.running) {
        const st = states.get(id)
        if (st === 'LOADING' || st === 'UNLOADING') a.kind = st
      }
      return
    }
    for (const [id, s] of states) {
      if (s !== 'LOADING' && s !== 'UNLOADING') continue
      const a = this.running.get(id)
      if (a && a.kind === s && a.leavingAt === null) {
        a.guess = false
        continue
      }
      if (a) this.complete(id, a)
      this.begin(id, s, now, false)
    }
    for (const [id, a] of this.running) {
      if (states.get(id) === a.kind || a.leavingAt !== null) continue
      // 미리 시작한 이재는 API 가 아직 못 봤을 수 있다 — 확인 시간 안이면 그대로 둔다
      if (a.guess && now - a.start < GUESS_MS) continue
      a.leavingAt = now
    }
  }

  private steps(kind: TransferKind, id: string): Step[] {
    const base = transferSteps(kind, id)
    return this.speed > 1 ? base.map((s) => ({ ...s, dur: s.dur / this.speed })) : base
  }

  private begin(id: string, kind: TransferKind, now: number, guess: boolean) {
    const steps = this.steps(kind, id)
    this.running.set(id, { kind, start: now, steps, total: stepsTotal(steps), leavingAt: null, guess })
  }

  cancelGuess(id: string, now: number) {
    const a = this.running.get(id)
    if (!a || !a.guess) return
    this.running.delete(id)
    this.doneAt.set(id, now)
  }

  guessStart(id: string, kind: TransferKind, now: number) {
    if (now - this.lastFeedAt < LOG_MODE_MS) return
    if (this.running.has(id)) return
    const done = this.doneAt.get(id)
    if (done !== undefined && now - done < REGUESS_MS) return
    this.begin(id, kind, now, true)
  }

  /** 반송 명령 포트(TRF/LIFT_ORDER port_id) */
  setPorts(ports: ReadonlyMap<string, string>) {
    this.ports = ports
  }

  private complete(id: string, a: Active, now = 0) {
    if (a.kind === 'UNLOADING') this.loaded.add(id)
    else this.loaded.delete(id)
    this.running.delete(id)
    if (now) this.doneAt.set(id, now)
  }

  /** 단계표 위 시각(초) — 상태가 바뀐 뒤는 3배 빠르게 */
  private elapsed(a: Active, now: number): number {
    if (a.leavingAt === null) return (now - a.start) / 1000
    return (a.leavingAt - a.start) / 1000 + ((now - a.leavingAt) / 1000) * 3
  }

  at(id: string, now: number): TransferSnapshot | null {
    const a = this.running.get(id)
    if (!a) return null
    const logMode = now - this.lastFeedAt < LOG_MODE_MS
    if (logMode) {
      // 로그 모드: 이 차의 호이스트 로그가 끊기면 끝낸다 — 다 올라온 뒤면 바로(이재 끝), 내려간 채면 HOIST_HOLD_MS 까지 마지막 위치 그대로
      const hl = this.logs.get(id)
      const limit = hl && hl.act > HOIST_DOWN_MM ? HOIST_HOLD_MS : HOIST_FRESH_MS
      if (!hl || now - hl.at >= limit) {
        if (hl?.bottom) this.complete(id, a, now)
        else this.running.delete(id)
        this.logs.delete(id)
        this.shownHoist.delete(id)
        return null
      }
    }
    // 미리 시작했는데 확인이 안 옴(정거장에 잠깐 선 것뿐) — 이재 없던 것으로 지운다
    if (a.guess && a.leavingAt === null && now - a.start >= GUESS_MS) {
      this.running.delete(id)
      this.doneAt.set(id, now)
      return null
    }
    const t = this.elapsed(a, now)
    if (t >= a.total && a.leavingAt !== null) {
      this.complete(id, a, now)
      return null
    }
    const snap = snapshotAt(a.kind, a.steps, Math.min(t, a.total))
    if (a.guess) snap.tentative = true
    // 호이스트 로그가 따끈하면(로그 모드에서는 위에서 끝내지 않은 동안 마지막 값도) 그 값으로: 내림 → 바닥(집기 · 놓기) → 올림
    const h = this.logs.get(id)
    if (h && (logMode || now - h.at < HOIST_FRESH_MS) && (h.target > 0 || h.max > 0)) {
      // 목표를 모르면 본 것 중 가장 깊은 곳(아직 내려가는 중이면 그만큼이 바닥처럼 보이지 않게 최소 2.5 m)을 기준으로
      const depth = h.target > 0 ? h.target : Math.max(h.max, h.bottom ? 1 : 2500)
      const f = Math.max(0, Math.min(1, h.act / depth))
      snap.hoist = f
      snap.phase = !h.bottom ? 'hoist-down' : h.act < h.max - 1 ? 'hoist-up' : 'grip'
      snap.handed = h.bottom
      snap.foup = a.kind === 'UNLOADING' ? (h.bottom ? 'vehicle' : 'port') : h.bottom ? 'port' : 'vehicle'
      snap.tentative = false
    }
    // 호이스트 깊이는 바로 쓰지 않고 HOIST_SMOOTH_MS 로 따라간다 — 로그를 그대로 쓰면 5초 601프레임 중 움직인 프레임이 10 ~ 97번,
    // 한 프레임에 깊이가 크게 뛰면 줄이 뚝뚝 끊겨 보인다
    const sh = this.shownHoist.get(id)
    if (sh && now - sh.t < 1000) {
      sh.v += (snap.hoist - sh.v) * (1 - Math.exp(-Math.max(0, now - sh.t) / HOIST_SMOOTH_MS))
      sh.t = now
      snap.hoist = sh.v
    } else this.shownHoist.set(id, { v: snap.hoist, t: now })
    const port = this.ports.get(id)
    if (port) snap.portId = port
    return snap
  }

  carrying(id: string): boolean {
    return this.loaded.has(id)
  }

  get active(): number {
    return this.running.size
  }

  mainState(id: string): string | null {
    return this.states.get(id) ?? null
  }
}
