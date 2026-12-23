// 차량을 화면에 놓는 계산(DSH-514): 맵 자리 → 화면 점, 진행 방향, 같은 곳에 겹친 차량 펼치기, 클릭 판정.
// 그리기(render2d)와 클릭 판정(RailMapCanvas)이 같은 배치를 쓴다. 런타임 import는 순수 모듈만(Node 검사 스크립트).
import type { RailMapIndex } from '../railMapIndex.ts'
import { mapToScreen, type Size, type Viewport } from '../viewport.ts'
import { displayLinkOf, resolvePlace, type VehiclePosition } from './model.ts'

export interface VehicleOnScreen {
  position: VehiclePosition
  /** 화면 점(CSS px) — 겹침 펼치기 적용 후 */
  x: number
  y: number
  /** 펼치기 전 실제 자리(레일 위) */
  railX: number
  railY: number
  /** 화면 진행 방향 단위 벡터(모르면 0, 0) */
  hx: number
  hy: number
  /** 곡선 링크 위라 실제 궤적과 다름(화면은 양 끝 직선 위) */
  geometryEstimated: boolean
  /** 같은 자리에 겹친 차량 수(1이면 혼자) */
  stacked: number
}

/** 이 거리(px) 안에 겹친 차량은 진행 방향과 직각으로 펼친다. */
export const STACK_RADIUS = 7
const SPREAD = 9
/** 이 축척(1m당 px)보다 멀리서 볼 때는 펼치지 않는다 — 전체 보기에서 수백 대가 부채꼴로 퍼져 레일을 가리지 않게 */
export const SPREAD_MIN_PX_PER_M = 8

/** 화면 근처(여유 20px)에 보이는 차량만 배치한다. */
export function layoutVehicles(index: RailMapIndex, v: Viewport, size: Size, positions: readonly VehiclePosition[]): VehicleOnScreen[] {
  const out: VehicleOnScreen[] = []
  for (const position of positions) {
    const pt = resolvePlace(index, position.place)
    if (!pt) continue
    const [x, y] = mapToScreen(v, pt.x, pt.y)
    if (x < -20 || y < -20 || x > size.width + 20 || y > size.height + 20) continue
    let hx = 0
    let hy = 0
    // 진행 방향을 모르는 차량(정지 등)도 서 있는 레일 방향으로 놓는다(DSH-524 — 모양 통일)
    const dl = displayLinkOf(index, position)
    const l = dl !== undefined ? index.linkById.get(dl) : undefined
    if (l) {
      const a = index.nodeById.get(l.from)!
      const b = index.nodeById.get(l.to)!
      const len = Math.hypot(b.x - a.x, b.y - a.y)
      if (len > 0) {
        hx = (b.x - a.x) / len
        hy = -(b.y - a.y) / len // 화면 Y는 아래가 +
      }
    }
    out.push({ position, x, y, railX: x, railY: y, hx, hy, geometryEstimated: pt.geometryEstimated, stacked: 1 })
  }
  // 같은 칸에 겹친 차량 묶기(차량 ID 순 — 프레임마다 순서가 바뀌지 않게)
  // DSH-530 칸 키는 문자열 대신 숫자(차량마다 문자열을 만들지 않게). 화면 근처(±20px)만 배치하므로 칸 번호는 -3 이상이고
  // 화면 폭이 수만 px 를 넘지 않아 (열 + 16) × 2^20 + (줄 + 16)이 칸마다 다르다 — 묶이는 차량 · 순서는 문자열 키와 같다
  const cells = new Map<number, VehicleOnScreen[]>()
  for (const o of out) {
    const k = (Math.round(o.x / STACK_RADIUS) + 16) * 1048576 + (Math.round(o.y / STACK_RADIUS) + 16)
    const c = cells.get(k)
    if (c) c.push(o)
    else cells.set(k, [o])
  }
  const spread = v.scale * 1000 >= SPREAD_MIN_PX_PER_M
  for (const group of cells.values()) {
    if (group.length < 2) continue
    // 멀리서 볼 때는 펼치지 않고 겹친 수만 적어 둔다(그리기에서 대수 표시)
    if (!spread) {
      for (const g of group) g.stacked = group.length
      continue
    }
    group.sort((a, b) => a.position.vehicleId.localeCompare(b.position.vehicleId))
    const { hx, hy } = group.find((g) => g.hx || g.hy) ?? { hx: 1, hy: 0 }
    const nx = -hy
    const ny = hx
    group.forEach((g, i) => {
      const s = (i - (group.length - 1) / 2) * SPREAD
      g.x = g.railX + nx * s
      g.y = g.railY + ny * s
      g.stacked = group.length
    })
  }
  return out
}

/**
 * 화면 점 반경 안에서 가장 가까운 차량과 같은 자리(1px 안)에 그려진 차량들(ID 순).
 * 펼쳐 그린 이웃 차량은 넣지 않는다 — 넣으면 돌아가며 고를 때 바로 누른 차량 대신 이웃이 골라진다.
 */
export function hitVehicles(layout: readonly VehicleOnScreen[], sx: number, sy: number, radius = 9): string[] {
  let best: VehicleOnScreen | null = null
  let bestD = Infinity
  for (const o of layout) {
    const d = Math.hypot(o.x - sx, o.y - sy)
    if (d <= radius && (d < bestD || (d === bestD && best && o.position.vehicleId < best.position.vehicleId))) {
      best = o
      bestD = d
    }
  }
  if (!best) return []
  const { x, y } = best
  return layout
    .filter((o) => Math.abs(o.x - x) <= 1 && Math.abs(o.y - y) <= 1)
    .map((o) => o.position.vehicleId)
    .sort((a, b) => a.localeCompare(b))
}

/** 화면 점에서 가장 가까운 차량(반경 px 안). */
export function hitVehicle(layout: readonly VehicleOnScreen[], sx: number, sy: number, radius = 9): string | null {
  return hitVehicles(layout, sx, sy, radius)[0] ?? null
}

/**
 * 같은 자리를 다시 눌렀을 때 고를 차량: 지금 고른 차량이 후보에 있으면 그다음(돌아가며), 없으면 가장 가까운 차량.
 * 전체 보기처럼 차량이 같은 픽셀에 겹쳐 펼쳐지지 않을 때 하나씩 고를 수 있게 한다.
 */
export function nextVehicleAt(candidates: readonly string[], current: string | null): string | null {
  if (candidates.length === 0) return null
  const i = current === null ? -1 : candidates.indexOf(current)
  return candidates[(i + 1) % candidates.length]
}

/** DSH-524 마우스를 올린 차량 따라가기: 따라가는 차량에서 마우스가 이만큼(px) 벗어나면 놓는다 */
export const HOVER_RELEASE_PX = 14

/**
 * DSH-524 마우스를 올린 차량 따라가기: 마우스 자리(sx, sy)에서 따라갈 차량. 전체 보기보다 확대했을 때(enabled)만.
 * 따라가는 차량은 마우스 밑에 붙잡아 두므로, 그 차량이 마우스 근처(HOVER_RELEASE_PX)면 그대로 — 다른 차량이 스쳐 지나가도 바꾸지 않는다.
 * 벗어나면 그 자리 차량(없으면 null = 놓음).
 */
export function hoverTarget(layout: readonly VehicleOnScreen[], sx: number, sy: number, enabled: boolean, current: string | null): string | null {
  if (!enabled) return null
  if (current) {
    const o = layout.find((x) => x.position.vehicleId === current)
    if (o && Math.hypot(o.x - sx, o.y - sy) <= HOVER_RELEASE_PX) return current
  }
  return hitVehicle(layout, sx, sy)
}

/** 전체 보기보다 확대했는지 — 지금 축척이 전체 보기 축척보다 2% 넘게 크면 */
export const zoomedPastFit = (scale: number, fitScale: number) => scale > fitScale * 1.02
