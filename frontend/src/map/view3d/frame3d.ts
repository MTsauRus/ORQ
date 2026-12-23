// DSH-514 3D(2.5D) 좌표 규칙 — 맵 좌표(mm) ↔ 3D 장면 좌표(m)와 차량 배치. three.js에 기대지 않는 순수 함수(Node 검사 스크립트가 쓴다).
//
// - 맵의 X · Y는 그대로 쓴다: 장면 X = (x − 중심 x) / 1000, 장면 Z = −(y − 중심 y) / 1000, 위가 +Y.
//   위에서 내려다보면(카메라 up = −Z) 2D 화면과 같은 방향(오른쪽 +x, 위쪽 +y)이다.
// - 맵에 높이(Z)가 없다. 레일 높이 · 차량이 매달린 깊이 · 설비 높이는 **시각화용 가정값**이고 실제 설비 치수가 아니다.
// - 차량 자리와 진행 방향은 2D와 같은 함수(resolvePlace, 진행 방향 링크)로 정한다 — 같은 VehiclePosition이면 같은 자리.
import { displayLinkOf, resolvePlace, type MotionState, type PositionKind, type VehiclePosition } from '../position/model.ts'
import type { MapBounds } from '../model.ts'
import type { RailMapIndex } from '../railMapIndex.ts'

/** 레일 높이(가정, m). 실제 천장 레일 높이 아님 */
export const RAIL_HEIGHT_M = 3
/** 차량 몸체 중심이 레일 아래로 내려온 깊이(가정, m) */
export const VEHICLE_DROP_M = 0.45
/** 설비 상자 높이(가정, m). 원본에는 바닥 면적(폭 · 높이 = 평면 크기)만 있다 */
export const EQUIPMENT_HEIGHT_M = 1.8

export interface Frame3D {
  /** 장면 원점이 되는 맵 좌표(mm) — 큰 좌표로 생기는 부동소수 오차를 줄이려고 맵 중심을 원점으로 둔다 */
  cx: number
  cy: number
}

export function frameFor(bounds: MapBounds | null): Frame3D {
  if (!bounds) return { cx: 0, cy: 0 }
  return { cx: (bounds.minX + bounds.maxX) / 2, cy: (bounds.minY + bounds.maxY) / 2 }
}

/** 맵(mm) → 장면(m). h = 높이(m) */
export function toScene(f: Frame3D, x: number, y: number, h = RAIL_HEIGHT_M): [number, number, number] {
  return [(x - f.cx) / 1000, h, -(y - f.cy) / 1000]
}

/** 장면(m)의 X · Z → 맵(mm) */
export function fromScene(f: Frame3D, sx: number, sz: number): [number, number] {
  return [sx * 1000 + f.cx, -sz * 1000 + f.cy]
}

export interface Vehicle3D {
  position: VehiclePosition
  /** 맵 좌표(mm) — 2D와 같은 resolvePlace 결과 */
  x: number
  y: number
  /** 장면 좌표(m) — 차량 몸체 중심 */
  sx: number
  sy: number
  sz: number
  /** Y축 회전(rad): 몸체의 앞(+X)이 진행 방향. 진행 방향을 모르면 null */
  yaw: number | null
  state: MotionState
  kind: PositionKind
  /** 곡선 링크 위 등 좌표 자체가 근사(화면은 양 끝 직선 위, 실제 궤적과 다름) */
  geometryEstimated: boolean
}

/** 진행 방향 링크의 맵 방향(단위 벡터, mm 축). 2D vehicleLayer와 같은 규칙 */
export function headingOf(index: RailMapIndex, p: VehiclePosition): [number, number] | null {
  // 진행 방향을 모르면(정지 등) 서 있는 레일 방향(DSH-524 — 2D 와 같은 규칙, displayLinkOf)
  const dl = displayLinkOf(index, p)
  const l = dl !== undefined ? index.linkById.get(dl) : undefined
  if (!l) return null
  const a = index.nodeById.get(l.from)
  const b = index.nodeById.get(l.to)
  if (!a || !b) return null
  const len = Math.hypot(b.x - a.x, b.y - a.y)
  return len > 0 ? [(b.x - a.x) / len, (b.y - a.y) / len] : null
}

/** 맵 방향(dx, dy) → Y축 회전. 장면 방향은 (dx, −dy)이고, Y축으로 θ 돌리면 +X가 (cos θ, 0, −sin θ)가 되므로 θ = atan2(dy, dx) */
export const yawOf = (dx: number, dy: number) => Math.atan2(dy, dx)

/** 차량을 장면에 놓는다. 맵에 없는 자리(resolvePlace null)는 2D처럼 빼고 그리지 않는다. 2D의 겹침 펼치기는 화면 표시용이라 하지 않는다 */
export function placeVehicles3D(index: RailMapIndex, f: Frame3D, positions: readonly VehiclePosition[]): Vehicle3D[] {
  const out: Vehicle3D[] = []
  for (const position of positions) {
    const pt = resolvePlace(index, position.place)
    if (!pt) continue
    const [sx, sy, sz] = toScene(f, pt.x, pt.y, RAIL_HEIGHT_M - VEHICLE_DROP_M)
    const h = headingOf(index, position)
    out.push({
      position,
      x: pt.x,
      y: pt.y,
      sx,
      sy,
      sz,
      yaw: h ? yawOf(h[0], h[1]) : null,
      state: position.state,
      kind: position.kind,
      geometryEstimated: pt.geometryEstimated,
    })
  }
  return out
}

/** 카메라와 바라보는 점 사이 거리(m)에 따른 표시 단계. 멀면 노드 · 포트 · 설비를 숨긴다(2D LOD와 같은 목적) */
export interface Lod3D {
  equipment: boolean
  nodes: boolean
  ports: boolean
  /** 차량 표시 크기 배율(멀리서도 보이게 — 실제 차량 크기 아님) */
  vehicleScale: number
}

export function lod3dFor(distanceM: number): Lod3D {
  return {
    equipment: distanceM < 600,
    nodes: distanceM < 300,
    ports: distanceM < 120,
    vehicleScale: Math.min(40, Math.max(1, distanceM / 60)),
  }
}
