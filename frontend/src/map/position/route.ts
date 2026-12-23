// 두 관측 자리 사이의 레일 경로 복원(DSH-514). 레일 방향(일방통행)을 지킨다.
// 순서: 같은 링크 안 → 두 노드를 잇는 링크 → 로그 경로(MOT/ROUTE_PLAN) → 방향 그래프 최단 경로(추정).
// 최단 경로와 길이가 거의 같은 다른 경로가 있으면 하나로 정하지 않는다(ambiguous). 런타임 import는 같은 폴더 · 상위 순수 모듈만.
import { linkKey, type RailMapIndex } from '../railMapIndex.ts'
import type { MapPlace, RouteIssue, RouteSource } from './model.ts'

/** 링크 하나 위의 구간(offset mm). */
export interface Segment {
  link: number
  from: number
  to: number
}

export interface Route {
  ok: true
  source: RouteSource
  segments: Segment[]
  length: number
}

export interface RouteFailure {
  ok: false
  issue: Exclude<RouteIssue, 'gap'>
}

/** 최단 경로와 이 비율 안으로 가까운 다른 경로가 있으면 ambiguous. */
export const AMBIGUOUS_RATIO = 0.02

/** 노드 u → v 경로(노드 순서). 같은 노드면 [u]. */
type NodeRoute = { ok: true; nodes: number[]; source: RouteSource } | RouteFailure

interface HeapItem {
  d: number
  n: number
  /** 직전 노드(-1 = 출발) */
  p: number
}

/** 거리 오름차순 이진 힙. */
class MinHeap {
  private a: HeapItem[] = []
  get size() {
    return this.a.length
  }
  push(x: HeapItem) {
    const a = this.a
    a.push(x)
    let i = a.length - 1
    while (i > 0) {
      const p = (i - 1) >> 1
      if (a[p].d <= a[i].d) break
      ;[a[p], a[i]] = [a[i], a[p]]
      i = p
    }
  }
  pop(): HeapItem {
    const a = this.a
    const top = a[0]
    const last = a.pop()!
    if (a.length) {
      a[0] = last
      let i = 0
      for (;;) {
        const l = i * 2 + 1
        const r = l + 1
        let m = i
        if (l < a.length && a[l].d < a[m].d) m = l
        if (r < a.length && a[r].d < a[m].d) m = r
        if (m === i) break
        ;[a[m], a[i]] = [a[i], a[m]]
        i = m
      }
    }
    return top
  }
}

/**
 * 방향 그래프에서 u → v 최단 경로와 두 번째로 짧은 경로(서로 다른 걸음) 길이.
 * 노드마다 두 번까지 꺼내는 Dijkstra라, 갈림길이 경로 중간 어디에 있어도 같은 길이 두 경로를 잡는다.
 * maxLength를 넘는 경로는 보지 않는다.
 */
export function shortestNodeRoute(index: RailMapIndex, u: number, v: number, maxLength: number, classifyFailure = true): NodeRoute {
  if (u === v) return { ok: true, nodes: [u], source: 'same' }
  if (!index.nodeById.has(u) || !index.nodeById.has(v)) return { ok: false, issue: 'unreachable' }
  const pops = new Map<number, number>()
  /** 노드를 처음 꺼냈을 때(최단)의 직전 노드 */
  const prev = new Map<number, number>()
  const heap = new MinHeap()
  heap.push({ d: 0, n: u, p: -1 })
  let best: number | undefined
  let second: number | undefined
  while (heap.size) {
    const { d, n, p } = heap.pop()
    const c = pops.get(n) ?? 0
    if (c >= 2) continue
    pops.set(n, c + 1)
    if (c === 0) prev.set(n, p)
    if (n === v) {
      if (c === 0) best = d
      else {
        second = d
        break
      }
    }
    for (const l of index.linksFrom.get(n) ?? []) {
      const nd = d + l.length
      if (nd <= maxLength && (pops.get(l.to) ?? 0) < 2) heap.push({ d: nd, n: l.to, p: n })
    }
  }
  // 실패 이유 구분(시간 안에 못 감 vs 아예 못 감)은 맵 전체를 훑으므로, 필요 없을 때는 건너뛴다
  if (best === undefined) return { ok: false, issue: classifyFailure && maxLength !== Infinity && reachable(index, u, v) ? 'too-far' : classifyFailure ? 'unreachable' : 'too-far' }
  if (second !== undefined && second - best <= Math.max(1, best * AMBIGUOUS_RATIO)) return { ok: false, issue: 'ambiguous' }
  const nodes = [v]
  for (let n = v; n !== u; ) {
    n = prev.get(n)!
    nodes.push(n)
  }
  nodes.reverse()
  return { ok: true, nodes, source: nodes.length === 2 ? 'direct-link' : 'graph-shortest' }
}

/** 거리와 상관없이 u에서 v로 레일 방향을 따라 갈 수 있는지. */
function reachable(index: RailMapIndex, u: number, v: number): boolean {
  const seen = new Set([u])
  const stack = [u]
  while (stack.length) {
    const n = stack.pop()!
    if (n === v) return true
    for (const l of index.linksFrom.get(n) ?? []) {
      if (!seen.has(l.to)) {
        seen.add(l.to)
        stack.push(l.to)
      }
    }
  }
  return false
}

/** 로그 경로(노드 순서)에 u, v가 이 순서로 있고 사이가 모두 맵 링크면 그 구간. */
export function nodeRouteFromPath(index: RailMapIndex, path: readonly number[], u: number, v: number): number[] | null {
  const i = path.indexOf(u)
  if (i < 0) return null
  const j = path.indexOf(v, i + 1)
  if (j < 0) return null
  const nodes = path.slice(i, j + 1)
  for (let k = 0; k + 1 < nodes.length; k++) if (!index.linkByEnds.has(linkKey(nodes[k], nodes[k + 1]))) return null
  return nodes
}

/** 자리를 '노드에서 시작 · 노드로 끝나는' 형태로 바꾼다: 링크 위면 그 링크의 끝/시작 노드와 남은 구간. */
function headOf(index: RailMapIndex, p: MapPlace): { node: number; lead: Segment | null } | null {
  if ('node' in p) return index.nodeById.has(p.node) ? { node: p.node, lead: null } : null
  const l = index.linkById.get(p.link)
  if (!l) return null
  if (p.offset >= l.length) return { node: l.to, lead: null }
  return { node: l.to, lead: { link: l.id, from: Math.max(0, p.offset), to: l.length } }
}

function tailOf(index: RailMapIndex, p: MapPlace): { node: number; tail: Segment | null } | null {
  if ('node' in p) return index.nodeById.has(p.node) ? { node: p.node, tail: null } : null
  const l = index.linkById.get(p.link)
  if (!l) return null
  if (p.offset <= 0) return { node: l.from, tail: null }
  return { node: l.from, tail: { link: l.id, from: 0, to: Math.min(l.length, p.offset) } }
}

/**
 * 자리 a → b 레일 경로.
 * @param paths 이 구간에 유효한 로그 경로들(최근 것부터). 두 노드가 순서대로 있으면 그걸 쓴다
 * @param maxLength 이보다 긴 경로는 시간 안에 갈 수 없는 것으로 본다(mm)
 * @param classifyFailure 실패했을 때 'unreachable'과 'too-far'를 구분할지(맵 전체 탐색 — 짧은 거리 확인에는 끈다)
 */
export function routeBetween(
  index: RailMapIndex,
  a: MapPlace,
  b: MapPlace,
  paths: readonly (readonly number[])[],
  maxLength: number,
  classifyFailure = true,
): Route | RouteFailure {
  // 같은 링크 안에서 앞으로
  if ('link' in a && 'link' in b && a.link === b.link && b.offset >= a.offset) {
    return { ok: true, source: 'same', segments: b.offset > a.offset ? [{ link: a.link, from: a.offset, to: b.offset }] : [], length: b.offset - a.offset }
  }
  if ('node' in a && 'node' in b && a.node === b.node) return { ok: true, source: 'same', segments: [], length: 0 }
  const h = headOf(index, a)
  const t = tailOf(index, b)
  if (!h || !t) return { ok: false, issue: 'unreachable' }
  const leadLen = h.lead ? h.lead.to - h.lead.from : 0
  const tailLen = t.tail ? t.tail.to - t.tail.from : 0
  const budget = maxLength - leadLen - tailLen
  // 링크 앞뒤 조각만으로 허용 거리를 넘으면 탐색할 필요가 없다(실패 이유 구분이 필요 없을 때)
  if (budget < 0 && !classifyFailure) return { ok: false, issue: 'too-far' }

  let nodes: number[] | null = null
  let source: RouteSource = 'same'
  if (h.node === t.node) {
    nodes = [h.node]
  } else if (index.linkByEnds.has(linkKey(h.node, t.node))) {
    nodes = [h.node, t.node]
    source = 'direct-link'
  } else {
    for (const p of paths) {
      nodes = nodeRouteFromPath(index, p, h.node, t.node)
      if (nodes) {
        source = 'log-path'
        break
      }
    }
    if (!nodes) {
      const r = shortestNodeRoute(index, h.node, t.node, budget < 0 ? 0 : budget, classifyFailure)
      if (!r.ok) return r
      nodes = r.nodes
      source = r.source
    }
  }
  const segments: Segment[] = []
  if (h.lead) segments.push(h.lead)
  for (let k = 0; k + 1 < nodes.length; k++) {
    const l = index.linkByEnds.get(linkKey(nodes[k], nodes[k + 1]))!
    segments.push({ link: l.id, from: 0, to: l.length })
  }
  if (t.tail) segments.push(t.tail)
  const length = segments.reduce((s, x) => s + (x.to - x.from), 0)
  if (length > maxLength) return { ok: false, issue: 'too-far' }
  if (source === 'same' && segments.length > 0) source = 'direct-link'
  return { ok: true, source, segments, length }
}

/** 경로 위 distance(mm) 지점의 자리. */
export function placeAlong(route: Route, distance: number): { link: number; offset: number } | null {
  let left = Math.max(0, Math.min(distance, route.length))
  for (const s of route.segments) {
    const len = s.to - s.from
    if (left <= len) return { link: s.link, offset: s.from + left }
    left -= len
  }
  const last = route.segments[route.segments.length - 1]
  return last ? { link: last.link, offset: last.to } : null
}
