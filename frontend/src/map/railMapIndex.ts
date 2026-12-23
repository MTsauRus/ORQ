// RailMap을 번호로 빨리 찾게 묶는다(DSH-514). 2D · 3D 렌더러와 차량 위치 계산(로그의 노드 · 링크 번호 → 좌표)이 같이 쓴다.
// 런타임 import가 없어야 한다(check-map-contract.ts가 Node로 실행).
import type { MapBay, MapLink, MapNode, MapPort, MapZcu, RailMap } from './model.ts'

export interface RailMapIndex {
  readonly map: RailMap
  readonly nodeById: ReadonlyMap<number, MapNode>
  readonly linkById: ReadonlyMap<number, MapLink>
  /** 노드에서 나가는 링크(분기면 2개 이상) */
  readonly linksFrom: ReadonlyMap<number, readonly MapLink[]>
  /** 노드로 들어오는 링크(합류면 2개 이상) */
  readonly linksTo: ReadonlyMap<number, readonly MapLink[]>
  /** 출발 → 도착 노드로 링크 찾기. 키는 linkKey(from, to) */
  readonly linkByEnds: ReadonlyMap<string, MapLink>
  readonly bayById: ReadonlyMap<string, MapBay>
  readonly portsByLink: ReadonlyMap<number, readonly MapPort[]>
  readonly zcuById: ReadonlyMap<string, MapZcu>
}

export const linkKey = (from: number, to: number) => `${from}>${to}`

function push<K, V>(m: Map<K, V[]>, k: K, v: V) {
  const list = m.get(k)
  if (list) list.push(v)
  else m.set(k, [v])
}

/** parseRailMap을 통과한 맵이라고 본다(참조 검사는 거기서 한다). */
export function indexRailMap(map: RailMap): RailMapIndex {
  const linksFrom = new Map<number, MapLink[]>()
  const linksTo = new Map<number, MapLink[]>()
  const linkByEnds = new Map<string, MapLink>()
  for (const l of map.links) {
    push(linksFrom, l.from, l)
    push(linksTo, l.to, l)
    linkByEnds.set(linkKey(l.from, l.to), l)
  }
  const portsByLink = new Map<number, MapPort[]>()
  for (const p of map.ports) push(portsByLink, p.link, p)
  return {
    map,
    nodeById: new Map(map.nodes.map((n) => [n.id, n])),
    linkById: new Map(map.links.map((l) => [l.id, l])),
    linksFrom,
    linksTo,
    linkByEnds,
    bayById: new Map(map.bays.map((b) => [b.id, b])),
    portsByLink,
    zcuById: new Map(map.zcus.map((z) => [z.id, z])),
  }
}

/** 링크 출발 노드에서 distance(mm)만큼 간 직선 위 좌표. 곡선 링크면 estimated=true(형상을 모르므로 현으로 근사). */
export function pointOnLink(index: RailMapIndex, linkId: number, distance: number): { x: number; y: number; estimated: boolean } | null {
  const l = index.linkById.get(linkId)
  if (!l) return null
  const a = index.nodeById.get(l.from)
  const b = index.nodeById.get(l.to)
  if (!a || !b) return null
  const chord = Math.hypot(b.x - a.x, b.y - a.y)
  const along = Math.min(Math.max(distance, 0), chord)
  const t = chord === 0 ? 0 : along / chord
  return { x: a.x + (b.x - a.x) * t, y: a.y + (b.y - a.y) * t, estimated: l.curve || along !== distance }
}
