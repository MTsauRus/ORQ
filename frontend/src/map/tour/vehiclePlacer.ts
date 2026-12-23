// DSH-531 3D 견학 모드: 차량을 그릴 자세(순수 모듈 — three.js · DOM 없음. Node 시험 scripts/check-tour-placer.ts 가 쓴다).
// 사용자 규칙(2026-11-15): 로그로 계산한 자리에 그린다 — 직선으로 따라가기 · 창 전환 뒤 따라잡기 같은 그림 보정을 하지 않는다.
// 예전 엔진은 그린 자리를 계산 자리 쪽으로 '직선 3D 거리'로 따라가게 해(SmoothDamp) 곡선 · 분기에서 레일을 가로질렀고, 창 전환 뒤 1.2초는
// 모든 차가 빠르게 미끄러졌고(CATCHUP), 앞차 간격 보정이 앞차가 뒤로 튈 때 뒤차를 뒤로 밀었다(verify/exp-*.mts 실험).
//
// 프레임 사이 레일 보간: 위치 워커는 계산 자리를 초당 30번 보내고 화면은 120Hz 안팎이라, 받은 자리에 그대로 그리면 4프레임 멈췄다 한 번에
// 움직였다(8 m/s 면 27 cm 씩 — 사용자 "뚝뚝 끊겨"). 그래서 그리는 시각을 워커 프레임 시각보다 delay(워커 간격 + 화면 프레임 여유)만큼
// 늦추고, 지금 그린 자리 → 새 계산 자리를 '레일 위(링크 · offset)'로 그 시간 동안 간다. 계산 자리가 일정 속도면 그린 속도도 그 속도다
// (화면 프레임에 맞춰 늦게 받아도 — 시험 check-tour-placer.ts). 같은 링크 · 바로 이어진 다음 링크(또는 그 사이 노드)일 때만 잇고,
// 그 밖(연결 안 됨 · 두 링크 넘게 · 무수신 · 프레임을 건너뜀)은 새 자리에 바로 놓는다. 계산 자리를 넘어가지 않는다.
//
// 남은 표시 보정 셋, 모두 차를 지난번 그린 자리보다 뒤로 옮기지 않는다:
//   - 앞차 간격: 같은 링크 앞차와 MIN_GAP_MM 보다 가까우면 뒤차를 간격만큼 뒤에 그린다. 그 자리가 지난번 자리보다 뒤면 지난번 자리
//     (계산 자리를 넘지 않게)에 둔다
//   - 정거장: 정거장 노드에 '서 있다'고 계산된 차는 포트 자리(링크 중간 — 실제로 서는 곳)에 그린다. 이미 포트 자리를 지나 그렸으면 쓰지 않는다
//   - 같은 링크에서 계산 자리가 HOLD_BACK_MAX_MM 안으로 뒤로 가면 그린 자리에 둔다(그보다 크게 뒤로 가면 새 자리에 바로 — 자리 다시 잡기)
import type { MapPlace, VehiclePosition } from '../position/model.ts'
import { poseOf, type Map3dIndex, type Pose3 } from './map3d.ts'

/** 앞차와 같은 링크에서 이보다 가까우면(mm) 뒤차를 이만큼 뒤에 그린다 — 차량 길이 0.9 m + 여유 */
export const MIN_GAP_MM = 1200
/** 지난번 계산 자리가 포트 자리보다 이만큼(mm) 넘게 앞이면 이미 지나간 것으로 본다(포트 자리로 되돌리지 않는다) */
export const SPOT_PAST_MM = 100
/** 워커 프레임 간격(ms) 추정 범위 · 처음 값 */
export const INTERVAL_MIN_MS = 20
export const INTERVAL_MAX_MS = 100
export const INTERVAL_START_MS = 1000 / 30
/** 그리는 시각 여유(ms): 워커 프레임을 화면 프레임에 맞춰 늦게 받는 만큼(60Hz 한 프레임). 이보다 늦게 받으면 그 프레임 동안 잠깐 선다 */
export const RECEIVE_SLACK_MS = 17
/** 같은 링크에서 이만큼(mm) 안으로 뒤로 간 계산 자리는 그린 자리에 둔다 */
export const HOLD_BACK_MAX_MM = 2000
/** 새 프레임 사이가 간격의 이 배수보다 길면(창 전환 · 멈춤) 모든 차를 새 자리에 바로 놓는다 */
const GAP_FRAMES = 3
/** 시계 차이를 한 프레임에 줄이는 최대(ms) · 늦춤을 바꾸는 문턱(ms) */
const OFFSET_SLEW_MS = 0.5
const DELAY_STEP_MS = 4

/** 차가 서는 포트 자리(링크 · 링크 시작에서 mm) */
export interface StationSpot {
  link: number
  offset: number
}

/** 차량 하나의 그리기 상태(객체를 다시 쓴다). x..dz = 마지막으로 그린 자세 */
export interface DrawSlot extends Pose3 {
  /** 마지막 계산 자리(간격 · 포트 자리 보정 후). link < 0 이면 노드(node) 위 */
  link: number
  offset: number
  node: number
  /** 노드 위일 때 방향을 정할 링크(-1 = 모름 → 지난번 그린 방향) */
  heading: number
  /** 마지막으로 그린 자리(링크 · offset 또는 노드) */
  dLink: number
  dOff: number
  dNode: number
  /** 이번 구간: 시작(ms, performance.now) · 걸리는 시간(ms) · l1 의 o1 에서 r1 만큼 간 뒤 l2 의 처음으로, 전체 total(mm). total < 0 = 새 자리에 바로 */
  t0: number
  dur: number
  l1: number
  o1: number
  r1: number
  l2: number
  total: number
  /** 구간 끝까지 그렸다(다음 프레임까지 다시 계산할 필요 없음) */
  settled: boolean
  drawnOnce: boolean
  /** 마지막으로 자리를 받은 새 프레임 번호 */
  frame: number
}

const offsetOf = (p: VehiclePosition) => (p.place as { offset: number }).offset
const byOffsetDesc = (a: VehiclePosition, b: VehiclePosition) => offsetOf(b) - offsetOf(a)

export class VehiclePlacer {
  private readonly idx: Map3dIndex
  private readonly spots: ReadonlyMap<number, StationSpot>
  private readonly slots = new Map<string, DrawSlot>()
  /** 링크 → 그 링크 위 차량(배열을 다시 쓴다) */
  private readonly byLink = new Map<number, VehiclePosition[]>()
  /** 이번 갱신에서 간격 보정한 차량 → 그릴 offset(mm, 계산 자리와 같은 링크) */
  private readonly gap = new Map<string, number>()
  private readonly tmpLink = { link: 0, offset: 0 }
  private readonly tmpNode = { node: 0 }
  private outLinks: Map<number, number> | null = null
  /** 워커 프레임 간격 추정(ms) */
  private intervalMs = INTERVAL_START_MS
  /** 그리는 시각 늦춤(ms) = 간격 + RECEIVE_SLACK_MS(천천히 바꿈) */
  private delayMs = INTERVAL_START_MS + RECEIVE_SLACK_MS
  /** 워커 시계 → 이 시계: 받은 시각 − 프레임 시각의 최솟값(늦게 받은 만큼은 빼지 않는다) */
  private clockOffset = Infinity
  private lastFrameAt = NaN
  private lastFrameNow = NaN
  private frameNo = 0
  private fresh = false
  /** 이번 새 프레임의 계산 시각(이 시계 ms) */
  private toTime = 0
  /** 이번 새 프레임은 모든 차를 새 자리에 바로 놓는다(처음 · 창 전환 뒤) */
  private jumpAll = true

  /** spots 는 엔진이 정거장을 만들며 채우는 Map 그대로(나중에 채워도 된다) */
  constructor(idx: Map3dIndex, spots: ReadonlyMap<number, StationSpot>) {
    this.idx = idx
    this.spots = spots
  }

  /** 지금 쓰는 워커 프레임 간격(ms) */
  get interval(): number {
    return this.intervalMs
  }

  /** 차량의 그리기 상태(아직 그린 적 없으면 undefined). x..dz = 마지막으로 그린 자세 */
  slot(id: string): DrawSlot | undefined {
    return this.slots.get(id)
  }

  /**
   * 갱신마다 처음에: now = 지금(performance.now), frameAt = 그 계산 자리를 만든 프레임 시각(워커 시계 — 같은 프레임이면 같은 값).
   * frameAt 이 없으면 지금 계산한 자리로 본다. 새 프레임이면 true(이때만 자리를 받는다)
   */
  beginFrame(now: number, frameAt?: number): boolean {
    const at = frameAt ?? now
    this.fresh = at !== this.lastFrameAt
    if (!this.fresh) return false
    // 시계 차이는 더 빨리 받은 프레임이 오면 줄인다 — 한 번에 0.5 ms 까지만(갑자기 바꾸면 그 순간 그린 속도가 바뀐다)
    const lag = now - at
    if (!Number.isFinite(this.clockOffset)) this.clockOffset = lag
    else if (lag < this.clockOffset) this.clockOffset = Math.max(lag, this.clockOffset - OFFSET_SLEW_MS)
    const sinceAt = at - this.lastFrameAt
    const sinceNow = now - this.lastFrameNow
    if (sinceAt > 0 && sinceAt < 4 * INTERVAL_MAX_MS) {
      this.intervalMs = Math.min(INTERVAL_MAX_MS, Math.max(INTERVAL_MIN_MS, this.intervalMs * 0.8 + sinceAt * 0.2))
    }
    // 그리는 늦춤은 간격 추정이 DELAY_STEP_MS 넘게 바뀔 때만 바꾼다(프레임마다 흔들리면 그린 속도가 흔들린다)
    const want = this.intervalMs + RECEIVE_SLACK_MS
    if (Math.abs(want - this.delayMs) > DELAY_STEP_MS) this.delayMs = want
    this.jumpAll = !(sinceNow <= GAP_FRAMES * this.intervalMs + this.delayMs)
    this.lastFrameAt = at
    this.lastFrameNow = now
    this.toTime = at + this.clockOffset
    this.frameNo++
    return true
  }

  /** 새 프레임마다 자리를 받기 전에 한 번: 같은 링크 위 앞차 간격 보정. 무수신 차량은 막는 앞차로 보지만 옮기지 않는다(마지막 자리일 뿐) */
  prepare(positions: readonly VehiclePosition[]) {
    this.gap.clear()
    for (const list of this.byLink.values()) list.length = 0
    for (const p of positions) {
      if (!('link' in p.place)) continue
      const list = this.byLink.get(p.place.link)
      if (list) list.push(p)
      else this.byLink.set(p.place.link, [p])
    }
    for (const [link, list] of this.byLink) {
      if (list.length < 2) continue
      list.sort(byOffsetDesc)
      let front = offsetOf(list[0])
      for (let k = 1; k < list.length; k++) {
        const p = list[k]
        const o = offsetOf(p)
        const allowed = front - MIN_GAP_MM
        if (o <= allowed || p.state === 'offline') {
          front = o
          continue
        }
        // 간격 자리(≤ 계산 자리). 지난번 자리보다 뒤면 뒤로 밀지 않고 지난번 자리에 둔다(계산 자리가 더 뒤면 계산 자리)
        const want = Math.max(0, allowed)
        const prev = this.slots.get(p.vehicleId)
        const prevOff = prev && prev.link === link ? prev.offset : -Infinity
        const draw = want >= prevOff ? want : Math.min(prevOff, o)
        this.gap.set(p.vehicleId, draw)
        front = draw
      }
    }
  }

  /** 정거장 노드에 서 있다고 계산된 차의 포트 자리. 이미 포트 자리를 지났으면(같은 링크 앞 · 그 노드 · 그 노드에서 나가는 링크) 없음 */
  private spotFor(p: VehiclePosition, prev: DrawSlot | undefined): StationSpot | undefined {
    if (p.state !== 'stopped' || !('node' in p.place)) return undefined
    const node = p.place.node
    const spot = this.spots.get(node)
    if (!spot || !prev) return spot
    if (prev.link === spot.link) return prev.offset > spot.offset + SPOT_PAST_MM ? undefined : spot
    if (prev.link < 0) return prev.node === node ? undefined : spot
    return this.idx.links.get(prev.link)?.from === node ? undefined : spot
  }

  /** 노드 → 그 노드에서 나가는 링크 하나(방향을 모를 때 쓰는 기본 방향) */
  private outLink(node: number): number | undefined {
    if (!this.outLinks) {
      this.outLinks = new Map()
      for (const l of this.idx.map.links) if (!this.outLinks.has(l.from)) this.outLinks.set(l.from, l.id)
    }
    return this.outLinks.get(node)
  }

  /** 링크 길이(mm) — poseOf 와 같은 기준 */
  private lenOf(link: number): number {
    const l = this.idx.links.get(link)
    if (l?.length && l.length > 0) return l.length
    return (this.idx.paths.get(link)?.total ?? 0) * 1000
  }

  /**
   * 새 프레임이면 p 의 계산 자리(간격 · 포트 자리 보정 후)를 받고 지금 그린 자리에서 그 자리로 가는 구간을 정한다. 같은 프레임이면 그대로.
   * 모르는 링크 · 노드면 null
   */
  place(p: VehiclePosition, now: number): DrawSlot | null {
    const id = p.vehicleId
    let s = this.slots.get(id)
    if (s && !this.fresh) return s
    const spot = this.spotFor(p, s)
    let link = -1
    let offset = 0
    let node = -1
    if (spot) {
      link = spot.link
      offset = spot.offset
    } else if ('link' in p.place) {
      link = p.place.link
      offset = this.gap.get(id) ?? p.place.offset
    } else node = p.place.node
    if (link >= 0 ? !this.idx.paths.has(link) || !this.idx.links.has(link) : !this.idx.nodes.has(node)) return s ?? null
    const heading = link >= 0 ? -1 : p.headingLink ?? -1
    const first = !s
    if (!s) {
      s = { x: 0, y: 0, z: 0, dx: 1, dy: 0, dz: 0, link, offset, node, heading, dLink: link, dOff: offset, dNode: node, t0: now, dur: 1, l1: -1, o1: 0, r1: 0, l2: -1, total: -1, settled: false, drawnOnce: false, frame: 0 }
      this.slots.set(id, s)
    } else {
      // 지금 그린 자리(지난 구간 위)를 구간 시작으로
      this.drawnPlace(s, now)
    }
    const skipped = s.frame !== this.frameNo - 1
    s.link = link
    s.offset = offset
    s.node = node
    s.heading = heading
    s.frame = this.frameNo
    s.settled = false
    s.t0 = now
    // 그리는 시각 = 프레임 시각 − delay. 지금(now − delay)부터 이 프레임 계산 시각까지 간다(늦게 받은 만큼 짧아진다)
    s.dur = Math.max(1, this.toTime - now + this.delayMs)
    s.l2 = -1
    s.total = -1
    if (first || skipped || this.jumpAll || p.state === 'offline') return s
    this.segment(s)
    return s
  }

  /** 그린 자리(dLink · dOff · dNode) → 계산 자리(link · offset · node) 레일 구간. 못 이으면 total = -1(새 자리에 바로) */
  private segment(s: DrawSlot) {
    const links = this.idx.links
    if (s.link >= 0) {
      if (s.dLink === s.link) {
        if (s.offset >= s.dOff) return this.seg(s, s.link, s.dOff, s.offset - s.dOff, -1)
        // 같은 링크에서 조금 뒤로: 그린 자리에 둔다
        if (s.dOff - s.offset <= HOLD_BACK_MAX_MM) return this.seg(s, s.dLink, s.dOff, 0, -1)
        return
      }
      const to = links.get(s.link)
      if (!to) return
      if (s.dLink >= 0 && links.get(s.dLink)?.to === to.from) {
        const r1 = Math.max(0, this.lenOf(s.dLink) - s.dOff)
        return this.seg(s, s.dLink, s.dOff, r1, s.link)
      }
      if (s.dLink < 0 && s.dNode === to.from) return this.seg(s, s.link, 0, s.offset, -1)
      return
    }
    // 계산 자리가 노드: 그린 링크의 끝 노드면 링크 끝까지(같은 노드면 그대로)
    if (s.dLink >= 0 && links.get(s.dLink)?.to === s.node) {
      return this.seg(s, s.dLink, s.dOff, Math.max(0, this.lenOf(s.dLink) - s.dOff), -1)
    }
  }

  private seg(s: DrawSlot, l1: number, o1: number, r1: number, l2: number) {
    s.l1 = l1
    s.o1 = o1
    s.r1 = r1
    s.l2 = l2
    s.total = l2 >= 0 ? r1 + (s.offset > 0 ? s.offset : 0) : r1
  }

  /** now 의 그린 자리를 dLink · dOff · dNode 에. 구간 끝이면 true */
  private drawnPlace(s: DrawSlot, now: number): boolean {
    if (s.total < 0) {
      s.dLink = s.link
      s.dOff = s.offset
      s.dNode = s.node
      return true
    }
    const a = Math.min(1, Math.max(0, (now - s.t0) / s.dur))
    const d = a * s.total
    if (s.l2 < 0 || d <= s.r1) {
      s.dLink = s.l1
      s.dOff = s.o1 + Math.min(d, s.r1)
    } else {
      s.dLink = s.l2
      s.dOff = d - s.r1
    }
    s.dNode = -1
    return a >= 1
  }

  /**
   * now 에 그릴 자세를 out 에 쓰고 슬롯에 기억한다(새 객체를 만들지 않는다). 노드 위인데 진행 링크를 모르면 지난번 그린 방향 그대로
   * (처음이면 그 노드에서 나가는 링크 방향) — 기본값(+X)으로 두면 선로 전환 지점에서 그 자리에서 돈다
   */
  poseAt(s: DrawSlot, now: number, out: Pose3): Pose3 {
    s.settled = this.drawnPlace(s, now)
    let place: MapPlace
    let heading: number | undefined
    let nodeOnly = false
    if (s.dLink >= 0) {
      this.tmpLink.link = s.dLink
      this.tmpLink.offset = s.dOff
      place = this.tmpLink
    } else {
      this.tmpNode.node = s.dNode
      place = this.tmpNode
      nodeOnly = s.heading < 0
      heading = nodeOnly ? this.outLink(s.dNode) : s.heading
    }
    if (!poseOf(this.idx, place, out, heading)) return out
    if (nodeOnly && s.drawnOnce) {
      out.dx = s.dx
      out.dy = s.dy
      out.dz = s.dz
    }
    s.x = out.x
    s.y = out.y
    s.z = out.z
    s.dx = out.dx
    s.dy = out.dy
    s.dz = out.dz
    s.drawnOnce = true
    return out
  }
}
