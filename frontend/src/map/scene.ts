// 2D 렌더러가 매 프레임 다시 만들지 않도록 맵을 한 번 정리해 둔 장면(DSH-514): 링크 선분 좌표, 객체별 공간 격자, 단계별 표시(LOD), 클릭 판정.
// 그리기(Canvas)와 분리돼 Node 검사 스크립트로 시험한다. 런타임 import는 같은 폴더의 순수 모듈만.
import type { MapBounds } from './model.ts'
import type { RailMapIndex } from './railMapIndex.ts'
import { SpatialGrid, distanceToSegment } from './spatialIndex.ts'
import { pxPerMeter, screenToMap, type Viewport } from './viewport.ts'

export type MapObjectKind = 'node' | 'link' | 'port' | 'equipment'

/** 화면에서 고른 것. id는 노드 · 링크면 로그 번호, 포트 · 설비면 이름. */
export type MapSelection = { kind: 'node' | 'link'; id: number } | { kind: 'port' | 'equipment' | 'vehicle'; id: string }

export interface Lod {
  /** 1m가 몇 px인지(판단 기준) */
  pxPerMeter: number
  nodes: boolean
  equipment: boolean
  ports: boolean
  labels: boolean
}

/**
 * 확대 단계별 표시. 전체 보기(1m ≈ 몇 px)에서는 레일 · 베이만, 가까이 갈수록 설비 → 노드 → 포트 → 이름 순서로 보인다.
 * 값은 실제 맵 전체 보기가 1m당 약 3~5px인 것을 보고 정했다(화면 크기에 따라 다름).
 */
export const LOD_THRESHOLDS = { equipment: 12, nodes: 25, ports: 60, labels: 140 } as const

export function lodFor(v: Viewport): Lod {
  const p = pxPerMeter(v)
  return {
    pxPerMeter: p,
    equipment: p >= LOD_THRESHOLDS.equipment,
    nodes: p >= LOD_THRESHOLDS.nodes,
    ports: p >= LOD_THRESHOLDS.ports,
    labels: p >= LOD_THRESHOLDS.labels,
  }
}

export interface MapScene {
  index: RailMapIndex
  /** 전체 보기 범위: 노드 · 포트와 설비 상자까지 포함(map.bounds는 설비 기준점만 포함). 객체가 없으면 null */
  extent: MapBounds | null
  /** 링크 i의 양 끝 [x1, y1, x2, y2]를 4i부터 */
  linkXY: Float64Array
  /** 링크 i의 베이 번호(map.bays 순서), 없으면 -1 */
  linkBay: Int32Array
  bayOrder: Map<string, number>
  linkGrid: SpatialGrid
  nodeGrid: SpatialGrid
  portGrid: SpatialGrid
  equipmentGrid: SpatialGrid
}

/** 격자 한 칸 크기(mm). 맵 긴 변의 1/64 정도, 최소 5m. */
function cellFor(b: MapBounds | null): number {
  if (!b) return 10_000
  return Math.max(5_000, Math.max(b.maxX - b.minX, b.maxY - b.minY) / 64)
}

export function buildScene(index: RailMapIndex): MapScene {
  const { map } = index
  const cell = cellFor(map.bounds)
  const bayOrder = new Map(map.bays.map((b, i) => [b.id, i]))
  const linkXY = new Float64Array(map.links.length * 4)
  const linkBay = new Int32Array(map.links.length)
  const linkGrid = new SpatialGrid(cell, map.links.length)
  map.links.forEach((l, i) => {
    const a = index.nodeById.get(l.from)!
    const b = index.nodeById.get(l.to)!
    linkXY.set([a.x, a.y, b.x, b.y], i * 4)
    linkBay[i] = l.bay === null ? -1 : (bayOrder.get(l.bay) ?? -1)
    linkGrid.insert(i, Math.min(a.x, b.x), Math.min(a.y, b.y), Math.max(a.x, b.x), Math.max(a.y, b.y))
  })
  const nodeGrid = new SpatialGrid(cell, map.nodes.length)
  map.nodes.forEach((n, i) => nodeGrid.insert(i, n.x, n.y, n.x, n.y))
  const portGrid = new SpatialGrid(cell, map.ports.length)
  map.ports.forEach((p, i) => portGrid.insert(i, p.x, p.y, p.x, p.y))
  const equipmentGrid = new SpatialGrid(cell, map.equipment.length)
  map.equipment.forEach((e, i) =>
    equipmentGrid.insert(i, e.x - e.width / 2, e.y - e.height / 2, e.x + e.width / 2, e.y + e.height / 2),
  )
  const extent = map.bounds ? { ...map.bounds } : null
  if (extent) {
    for (const e of map.equipment) {
      extent.minX = Math.min(extent.minX, e.x - e.width / 2)
      extent.maxX = Math.max(extent.maxX, e.x + e.width / 2)
      extent.minY = Math.min(extent.minY, e.y - e.height / 2)
      extent.maxY = Math.max(extent.maxY, e.y + e.height / 2)
    }
    for (const p of map.ports) {
      extent.minX = Math.min(extent.minX, p.x)
      extent.maxX = Math.max(extent.maxX, p.x)
      extent.minY = Math.min(extent.minY, p.y)
      extent.maxY = Math.max(extent.maxY, p.y)
    }
  }
  return { index, extent, linkXY, linkBay, bayOrder, linkGrid, nodeGrid, portGrid, equipmentGrid }
}

/**
 * 화면 점(sx, sy)에서 가장 가까운 객체. 지금 보이는 것만 고를 수 있다(LOD).
 * 우선순위: 포트 · 노드(점) → 설비(상자) → 링크(선). tolerance는 CSS px.
 */
export function hitTest(scene: MapScene, v: Viewport, sx: number, sy: number, tolerance = 8): MapSelection | null {
  const { map } = scene.index
  const lod = lodFor(v)
  const [mx, my] = screenToMap(v, sx, sy)
  const r = tolerance / v.scale
  const box = { minX: mx - r, maxX: mx + r, minY: my - r, maxY: my + r }
  const ids: number[] = []

  let best: MapSelection | null = null
  let bestD = r
  if (lod.ports) {
    for (const i of scene.portGrid.query(box, ids)) {
      const p = map.ports[i]
      const d = Math.hypot(p.x - mx, p.y - my)
      if (d <= bestD) {
        bestD = d
        best = { kind: 'port', id: p.id }
      }
    }
  }
  if (lod.nodes) {
    for (const i of scene.nodeGrid.query(box, ids)) {
      const n = map.nodes[i]
      const d = Math.hypot(n.x - mx, n.y - my)
      if (d <= bestD) {
        bestD = d
        best = { kind: 'node', id: n.id }
      }
    }
  }
  if (best) return best
  if (lod.equipment) {
    // 상자가 겹치면 가장 작은 상자(격자 순서와 무관하게 정해지도록)
    let area = Infinity
    for (const i of scene.equipmentGrid.query(box, ids)) {
      const e = map.equipment[i]
      if (Math.abs(mx - e.x) <= e.width / 2 && Math.abs(my - e.y) <= e.height / 2 && e.width * e.height < area) {
        area = e.width * e.height
        best = { kind: 'equipment', id: e.id }
      }
    }
    if (best) return best
  }
  bestD = r
  for (const i of scene.linkGrid.query(box, ids)) {
    const o = i * 4
    const xy = scene.linkXY
    const d = distanceToSegment(mx, my, xy[o], xy[o + 1], xy[o + 2], xy[o + 3])
    if (d <= bestD) {
      bestD = d
      best = { kind: 'link', id: map.links[i].id }
    }
  }
  return best
}
