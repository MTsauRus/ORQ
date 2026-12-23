// DSH-531 3D 견학 모드 맵(GET /api/v1/map3d). 레일 맵에 높이 · 곡선 점 · 장비 높이 · 포트 높이를 붙인 것(bench/map3d/build_map3d.py).
// 높이와 곡선 모양은 원본 맵에 없어 규칙으로 정한 근사다(응답 assumptions). 노드 · 링크 번호는 레일 맵 · 실시간 위치와 같다.
// 순수 모듈(three.js · DOM 없음) — Node 시험 scripts/check-tour-map3d.ts 가 쓴다. 단위: 응답 mm, 장면 m(맵 중심 원점, +Y 위, 맵 +y → 장면 −Z).
import type { MapPlace } from '../position/model.ts'

export interface Map3dNode {
  id: number
  x: number
  y: number
  z: number
}

export interface Map3dLink {
  id: number
  from: number
  to: number
  bay?: string | null
  length?: number | null
  curve: boolean
  /** 양 끝 높이(mm) */
  z: [number, number]
  /** 곡선 링크의 점(mm, x · y · z). 없으면 양 끝을 잇는 직선 */
  points?: [number, number, number][]
}

export interface Map3dEquipment {
  id: string
  toolGroup?: string | null
  x: number
  y: number
  width: number
  depth: number
  height: number
}

/** OHT 가 FOUP 를 집고 놓는 곳(맵 Port 시트). 높이 · 옆 선반 자리는 map3d 규칙으로 붙인 근사 */
export interface Map3dPort {
  id: string
  /** EQPPort(장비 로드포트) · UTB(레일 아래 선반) · LSTB/RSTB(레일 왼쪽/오른쪽 선반) … */
  type?: string | null
  equipment?: string | null
  link?: number | null
  /** 링크 출발 노드에서 거리(mm) */
  distance?: number | null
  x: number
  y: number
  z: number
}

/** 레일에 매달린 선반(레일 높이를 바꾸면 같이 움직인다) */
export const isRailBuffer = (p: Pick<Map3dPort, 'type'>) => p.type === 'UTB' || p.type === 'LSTB' || p.type === 'RSTB'

/** 시연 정거장(build_map3d.py --stations): 차가 서서 FOUP 을 집고 놓는 노드. 좌표 = 그 노드(mm), z = 레일 높이 */
export interface Map3dStation {
  name: string
  node: number
  port?: string
  /** 차가 서는 자리(포트 링크 · 링크 시작에서 mm). 없으면 node 자리 */
  link?: number
  offset?: number
  x: number
  y: number
  z: number
}

export interface Map3d {
  schemaVersion: 1
  kind: 'map3d'
  unit: 'mm'
  bounds: { minX: number; minY: number; maxX: number; maxY: number } | null
  assumptions: string[]
  nodes: Map3dNode[]
  links: Map3dLink[]
  equipment: Map3dEquipment[]
  ports: Map3dPort[]
  /** 시연 정거장(없으면 빈 배열) */
  stations: Map3dStation[]
  /** 시연 설정(build_map3d.py --transfer-speed) — 이재 그림 속도를 생성기와 맞춘다 */
  demo?: { transferSpeed?: number }
}

export class Map3dContractError extends Error {}

/** 응답 모양 확인(필수 필드만, 숫자는 유한). 맞지 않으면 Map3dContractError */
export function parseMap3d(value: unknown): Map3d {
  const v = value as Partial<Map3d> | null
  if (!v || v.kind !== 'map3d' || v.schemaVersion !== 1 || !Array.isArray(v.nodes) || !Array.isArray(v.links)) {
    throw new Map3dContractError('3D 맵 응답 형식이 다릅니다(kind · schemaVersion · nodes · links)')
  }
  const fin = (n: unknown) => typeof n === 'number' && Number.isFinite(n)
  for (const n of v.nodes) if (!fin(n.id) || !fin(n.x) || !fin(n.y) || !fin(n.z)) throw new Map3dContractError('3D 맵 노드 형식이 다릅니다')
  for (const l of v.links) {
    if (!fin(l.id) || !fin(l.from) || !fin(l.to) || !Array.isArray(l.z) || l.z.length !== 2) throw new Map3dContractError('3D 맵 링크 형식이 다릅니다')
    if (l.points && (!Array.isArray(l.points) || l.points.length < 2)) throw new Map3dContractError('3D 맵 곡선 점 형식이 다릅니다')
  }
  return {
    schemaVersion: 1,
    kind: 'map3d',
    unit: 'mm',
    bounds: v.bounds ?? null,
    assumptions: Array.isArray(v.assumptions) ? v.assumptions : [],
    nodes: v.nodes,
    links: v.links,
    equipment: Array.isArray(v.equipment) ? v.equipment : [],
    ports: Array.isArray(v.ports) ? v.ports : [],
    demo:
      v.demo && typeof v.demo === 'object'
        ? { transferSpeed: typeof v.demo.transferSpeed === 'number' ? v.demo.transferSpeed : undefined }
        : undefined,
    stations: Array.isArray(v.stations)
      ? v.stations.filter((st) => st && typeof st.name === 'string' && fin(st.node) && fin(st.x) && fin(st.y) && fin(st.z))
      : [],
  }
}

/** 장면 좌표(m)와 진행 방향(장면 단위 벡터) */
export interface Pose3 {
  x: number
  y: number
  z: number
  /** 진행 방향(장면, 단위) — 모르면 +X */
  dx: number
  dy: number
  dz: number
}

interface LinkPath {
  /** 장면 좌표 점(m) [x, y, z]* */
  pts: Float64Array
  /** 누적 길이(m) */
  cum: Float64Array
  total: number
  /**
   * 점이 3개 넘는 경로(곡선)만: 방향 매듭 [x, y, z]* — 처음(s = 0) · 각 구간 가운데 · 끝(s = total) 순서로 (구간 수 + 2)개.
   * 방향은 매듭 사이를 이어서 구한다(tangentAt) — 구간 방향을 그대로 쓰면 구간이 바뀌는 프레임에 방향이 한 번에 꺾인다
   */
  tan?: Float64Array
}

export interface Map3dIndex {
  map: Map3d
  cx: number
  cy: number
  nodes: Map<number, Map3dNode>
  links: Map<number, Map3dLink>
  /** 링크 → 장면 경로(곡선이면 점 여러 개) */
  paths: Map<number, LinkPath>
  /** 링크 → 그 링크 위 포트(거리 순) */
  portsByLink: Map<number, Map3dPort[]>
  /** 포트 id → 포트 */
  portsById: Map<string, Map3dPort>
  /** 장면 범위(m) */
  extent: { minX: number; maxX: number; minZ: number; maxZ: number }
}

/** 맵(mm) → 장면(m): 맵 중심 원점, 높이(mm) → 장면 +Y, 맵 +y → 장면 −Z(위에서 보면 2D 와 같은 방향) */
export function sceneOf(idx: Pick<Map3dIndex, 'cx' | 'cy'>, x: number, y: number, z: number): [number, number, number] {
  return [(x - idx.cx) / 1000, z / 1000, -(y - idx.cy) / 1000]
}

export function indexMap3d(map: Map3d): Map3dIndex {
  const b = map.bounds
  const cx = b ? (b.minX + b.maxX) / 2 : 0
  const cy = b ? (b.minY + b.maxY) / 2 : 0
  const nodes = new Map(map.nodes.map((n) => [n.id, n]))
  const links = new Map(map.links.map((l) => [l.id, l]))
  const portsByLink = new Map<number, Map3dPort[]>()
  for (const p of map.ports) {
    if (p.link == null) continue
    const list = portsByLink.get(p.link) ?? []
    list.push(p)
    portsByLink.set(p.link, list)
  }
  for (const list of portsByLink.values()) list.sort((a, b) => (a.distance ?? 0) - (b.distance ?? 0))
  const portsById = new Map(map.ports.map((p) => [p.id, p]))
  const idx: Map3dIndex = { map, cx, cy, nodes, links, paths: new Map(), portsByLink, portsById, extent: { minX: Infinity, maxX: -Infinity, minZ: Infinity, maxZ: -Infinity } }
  for (const l of map.links) {
    const a = nodes.get(l.from)
    const z = nodes.get(l.to)
    if (!a || !z) continue
    const raw: [number, number, number][] = l.points && l.points.length >= 2 ? l.points : [[a.x, a.y, l.z[0]], [z.x, z.y, l.z[1]]]
    const pts = new Float64Array(raw.length * 3)
    const cum = new Float64Array(raw.length)
    raw.forEach((p, i) => {
      const s = sceneOf(idx, p[0], p[1], p[2])
      pts[i * 3] = s[0]
      pts[i * 3 + 1] = s[1]
      pts[i * 3 + 2] = s[2]
      if (i > 0) cum[i] = cum[i - 1] + Math.hypot(s[0] - pts[i * 3 - 3], s[1] - pts[i * 3 - 2], s[2] - pts[i * 3 - 1])
    })
    idx.paths.set(l.id, { pts, cum, total: cum[raw.length - 1], tan: raw.length > 2 ? tangentKnots(pts, cum) : undefined })
  }
  joinCurveEnds(idx)
  for (const n of map.nodes) {
    const [x, , zz] = sceneOf(idx, n.x, n.y, n.z)
    idx.extent.minX = Math.min(idx.extent.minX, x)
    idx.extent.maxX = Math.max(idx.extent.maxX, x)
    idx.extent.minZ = Math.min(idx.extent.minZ, zz)
    idx.extent.maxZ = Math.max(idx.extent.maxZ, zz)
  }
  return idx
}

/**
 * 맵 자리(링크 + offset 또는 노드) → 레일 위 장면 위치와 진행 방향. offset 은 링크 길이(length, 맵 기준) 대비 비율로 곡선 경로 위에 놓는다
 * (곡선 근사 경로의 실제 길이는 맵 길이와 다를 수 있어 비율로 맞춘다). 모르는 링크 · 노드면 null. out 을 주면 새 객체를 만들지 않는다.
 */
export function poseOf(idx: Map3dIndex, place: MapPlace, out?: Pose3, headingLink?: number): Pose3 | null {
  const o = out ?? { x: 0, y: 0, z: 0, dx: 1, dy: 0, dz: 0 }
  if ('node' in place) {
    const n = idx.nodes.get(place.node)
    if (!n) return null
    const [x, y, z] = sceneOf(idx, n.x, n.y, n.z)
    o.x = x
    o.y = y
    o.z = z
    const hp = headingLink !== undefined ? idx.paths.get(headingLink) : undefined
    if (hp?.tan) tangentAt(hp, 0, 1, o)
    else if (hp) dirAt(hp, 0, o)
    else {
      o.dx = 1
      o.dy = 0
      o.dz = 0
    }
    return o
  }
  const path = idx.paths.get(place.link)
  const link = idx.links.get(place.link)
  if (!path || !link) return null
  const len = link.length && link.length > 0 ? link.length : path.total * 1000
  const frac = Math.min(1, Math.max(0, place.offset / len))
  const s = frac * path.total
  // 누적 길이에서 구간 찾기(점이 9개 이하라 선형 탐색)
  let i = 1
  while (i < path.cum.length - 1 && path.cum[i] < s) i++
  const s0 = path.cum[i - 1]
  const seg = path.cum[i] - s0
  const t = seg > 0 ? (s - s0) / seg : 0
  const p = path.pts
  o.x = p[(i - 1) * 3] + (p[i * 3] - p[(i - 1) * 3]) * t
  o.y = p[(i - 1) * 3 + 1] + (p[i * 3 + 1] - p[(i - 1) * 3 + 1]) * t
  o.z = p[(i - 1) * 3 + 2] + (p[i * 3 + 2] - p[(i - 1) * 3 + 2]) * t
  // 방향: 곡선(점 여러 개)은 구간 방향을 이어서(위치는 그대로 꺾인 선 위 — 레일을 그린 자리), 직선은 그 구간 방향
  if (path.tan) tangentAt(path, s, i, o)
  else dirAt(path, i, o)
  return o
}

/**
 * 곡선 경로의 방향 매듭. 구간 i 의 방향은 그 구간 가운데에서 맞는 값으로 보고, 양 끝은 첫(마지막) 두 구간이 꺾이는 만큼 반 구간 더
 * 내다본 방향(곡선이 앞뒤 링크와 만나는 접선의 근사 — 남는 차이는 따라 타기 카메라의 followYaw 가 받는다)
 */
function tangentKnots(pts: Float64Array, cum: Float64Array): Float64Array {
  const segs = cum.length - 1
  const tan = new Float64Array((segs + 2) * 3)
  // 구간 방향(매듭 1 … segs). 길이 0 구간은 앞 구간 방향
  for (let i = 1; i <= segs; i++) {
    const dx = pts[i * 3] - pts[i * 3 - 3]
    const dy = pts[i * 3 + 1] - pts[i * 3 - 2]
    const dz = pts[i * 3 + 2] - pts[i * 3 - 1]
    const n = Math.hypot(dx, dy, dz)
    if (n > 0) {
      tan[i * 3] = dx / n
      tan[i * 3 + 1] = dy / n
      tan[i * 3 + 2] = dz / n
    } else if (i > 1) {
      tan[i * 3] = tan[i * 3 - 3]
      tan[i * 3 + 1] = tan[i * 3 - 2]
      tan[i * 3 + 2] = tan[i * 3 - 1]
    } else tan[i * 3] = 1
  }
  // 끝 매듭: near(끝 구간) 방향에서 next(그다음 구간) 방향과의 차이를 반 구간만큼 더
  const end = (at: number, near: number, next: number) => {
    const ln = cum[near] - cum[near - 1]
    const lx = cum[next] - cum[next - 1]
    const k = ln + lx > 0 ? ln / (ln + lx) : 0
    let n = 0
    for (let c = 0; c < 3; c++) {
      const v = tan[near * 3 + c] + (tan[near * 3 + c] - tan[next * 3 + c]) * k
      tan[at * 3 + c] = v
      n += v * v
    }
    n = Math.sqrt(n)
    for (let c = 0; c < 3; c++) tan[at * 3 + c] = n > 0 ? tan[at * 3 + c] / n : tan[near * 3 + c]
  }
  end(0, 1, 2)
  end(segs + 1, segs, segs - 1)
  return tan
}

/**
 * 곡선 경로의 양 끝 방향을 이웃 링크와 맞춘다 — 링크가 바뀌는 프레임에도 방향이 이어지게. 그 끝에 이웃(들어오는 · 나가는 링크)이 하나뿐일 때만:
 * 이웃이 직선이면 그 방향, 곡선이면 두 곡선 끝 방향의 가운데(양쪽이 같은 값을 쓴다). 이웃이 여럿이면(분기 · 합류) 내다본 방향 그대로
 */
function joinCurveEnds(idx: Map3dIndex) {
  const ins = new Map<number, number[]>()
  const outs = new Map<number, number[]>()
  for (const l of idx.map.links) {
    if (!idx.paths.has(l.id)) continue
    const i = ins.get(l.to)
    if (i) i.push(l.id)
    else ins.set(l.to, [l.id])
    const o = outs.get(l.from)
    if (o) o.push(l.id)
    else outs.set(l.from, [l.id])
  }
  // 모두 처음 매듭 값으로 구한 뒤 한꺼번에 쓴다(쓰는 순서에 따라 달라지지 않게)
  const todo: [Float64Array, number, number, number, number][] = []
  const plan = (tan: Float64Array, at: number, other: LinkPath, atStart: boolean) => {
    // 이웃의 맞닿은 끝 방향: 곡선이면 그 끝 매듭, 직선이면 그 구간 방향
    const n = other.cum.length
    let x: number
    let y: number
    let z: number
    if (other.tan) {
      const k = atStart ? n : 0
      x = other.tan[k * 3] + tan[at * 3]
      y = other.tan[k * 3 + 1] + tan[at * 3 + 1]
      z = other.tan[k * 3 + 2] + tan[at * 3 + 2]
    } else {
      x = other.pts[3] - other.pts[0]
      y = other.pts[4] - other.pts[1]
      z = other.pts[5] - other.pts[2]
    }
    const len = Math.hypot(x, y, z)
    if (len > 0) todo.push([tan, at, x / len, y / len, z / len])
  }
  for (const l of idx.map.links) {
    const path = idx.paths.get(l.id)
    if (!path?.tan) continue
    const before = ins.get(l.from)
    const after = outs.get(l.to)
    const prev = before?.length === 1 ? idx.paths.get(before[0]) : undefined
    const next = after?.length === 1 ? idx.paths.get(after[0]) : undefined
    if (prev && prev !== path) plan(path.tan, 0, prev, true)
    if (next && next !== path) plan(path.tan, path.cum.length, next, false)
  }
  for (const [tan, at, x, y, z] of todo) {
    tan[at * 3] = x
    tan[at * 3 + 1] = y
    tan[at * 3 + 2] = z
  }
}

/** 경로 길이 s(m, 구간 i 안)의 방향을 o.dx/dy/dz 에: s 앞뒤 방향 매듭 사이를 이어서(끊기지 않는다) */
function tangentAt(path: LinkPath, s: number, i: number, o: Pose3) {
  const tan = path.tan!
  const cum = path.cum
  const segs = cum.length - 1
  const mid = (cum[i - 1] + cum[i]) / 2
  // 매듭 a(자리 sa) → b = a + 1(자리 sb)
  let a = i
  let sa = mid
  let sb: number
  if (s < mid) {
    a = i - 1
    sa = a === 0 ? 0 : (cum[a - 1] + cum[a]) / 2
    sb = mid
  } else sb = i === segs ? path.total : (cum[i] + cum[i + 1]) / 2
  const t = sb > sa ? Math.min(1, Math.max(0, (s - sa) / (sb - sa))) : 0
  const b = a + 1
  const dx = tan[a * 3] + (tan[b * 3] - tan[a * 3]) * t
  const dy = tan[a * 3 + 1] + (tan[b * 3 + 1] - tan[a * 3 + 1]) * t
  const dz = tan[a * 3 + 2] + (tan[b * 3 + 2] - tan[a * 3 + 2]) * t
  const n = Math.hypot(dx, dy, dz)
  if (n > 0) {
    o.dx = dx / n
    o.dy = dy / n
    o.dz = dz / n
  } else dirAt(path, i, o)
}

/** 따라 타기 카메라가 차량 방향을 따라가는 시간(초) — 일정하게 도는 동안 이 시간만큼 뒤 방향을 본다 */
export const RIDE_YAW_FOLLOW_S = 0.08

/** 따라 타기 카메라 방향(yaw, 라디안)과 그 변화 속도(라디안/초) */
export interface YawFollow {
  yaw: number
  vel: number
}

/**
 * 카메라 방향만 차량 방향(target)을 따라가게 한다(임계 감쇠 — 넘어갔다 돌아오지 않는다). 차량을 그리는 자리 · 방향은 건드리지 않는다.
 * 방향이 한 번에 바뀌어도(분기 · 직선끼리 꺾인 노드 · 새 자리에 바로 놓임) 카메라는 followS 안팎에 걸쳐 돈다. st 를 바꿔 돌려준다
 */
export function followYaw(st: YawFollow, target: number, dt: number, followS = RIDE_YAW_FOLLOW_S): YawFollow {
  if (!(dt > 0)) return st
  const omega = 2 / followS
  // 가까운 쪽으로(±π 를 넘는 차이는 접는다)
  const diff = st.yaw - target
  const x = Math.atan2(Math.sin(diff), Math.cos(diff))
  const e = Math.exp(-omega * dt)
  const tmp = (st.vel + omega * x) * dt
  st.vel = (st.vel - omega * tmp) * e
  st.yaw = target + (x + tmp) * e
  return st
}

/** 구간 i(i-1 → i)의 방향을 o.dx/dy/dz 에. i = 0 이면 첫 구간 */
function dirAt(path: LinkPath, i: number, o: Pose3) {
  const k = Math.max(1, Math.min(i, path.cum.length - 1))
  const p = path.pts
  const dx = p[k * 3] - p[(k - 1) * 3]
  const dy = p[k * 3 + 1] - p[(k - 1) * 3 + 1]
  const dz = p[k * 3 + 2] - p[(k - 1) * 3 + 2]
  const n = Math.hypot(dx, dy, dz)
  if (n > 0) {
    o.dx = dx / n
    o.dy = dy / n
    o.dz = dz / n
  } else {
    o.dx = 1
    o.dy = 0
    o.dz = 0
  }
}

/**
 * 차량 자리에서 이재할 포트: 같은 링크 위에서 링크 출발 거리가 가장 가까운 포트(maxMm 안). 노드 위면 진행 링크(headingLink)의 처음(거리 0)으로 본다.
 * 없으면 null — 엔진은 바로 아래 바닥 로드포트 높이로 내린다.
 */
export function portAt(idx: Map3dIndex, place: MapPlace, headingLink?: number, maxMm = 2000): Map3dPort | null {
  const link = 'link' in place ? place.link : headingLink
  const offset = 'link' in place ? place.offset : 0
  if (link === undefined) return null
  const list = idx.portsByLink.get(link)
  if (!list) return null
  let best: Map3dPort | null = null
  let bestD = maxMm
  for (const p of list) {
    const d = Math.abs((p.distance ?? 0) - offset)
    if (d <= bestD) {
      best = p
      bestD = d
    }
  }
  return best
}

/** LOD 단계: 0 = 가까이(부품 모델) · 1 = 중간(단순 모델) · 2 = 멀리(상자) */
export type LodTier = 0 | 1 | 2

export interface LodConfig {
  /** 가까이 단계 거리(m)와 대수 상한 */
  nearM: number
  nearMax: number
  /** 중간 단계 거리(m)와 대수 상한 */
  midM: number
  midMax: number
  /** 단계를 오갈 때 깜빡이지 않게 경계에 두는 여유(m) */
  hysteresisM: number
}

export const DEFAULT_LOD: LodConfig = { nearM: 30, nearMax: 64, midM: 150, midMax: 1000, hysteresisM: 3 }

/**
 * 차량별 LOD 단계를 정한다. 거리 제곱(d2)만 쓰고 정렬은 상한을 넘을 때만 한다. prev 가 있으면 경계 여유(hysteresis)로
 * 바로 전 단계를 유지한다. 결과는 out(같은 길이)에 쓴다.
 */
export function assignLod(d2: Float64Array, n: number, cfg: LodConfig, prev: Uint8Array | null, out: Uint8Array): { near: number; mid: number } {
  const near2 = cfg.nearM * cfg.nearM
  const mid2 = cfg.midM * cfg.midM
  const nearH = (cfg.nearM + cfg.hysteresisM) ** 2
  const midH = (cfg.midM + cfg.hysteresisM) ** 2
  let near = 0
  let mid = 0
  for (let i = 0; i < n; i++) {
    const p = prev ? prev[i] : 2
    const d = d2[i]
    const t: LodTier = d <= (p === 0 ? nearH : near2) ? 0 : d <= (p <= 1 ? midH : mid2) ? 1 : 2
    out[i] = t
    if (t === 0) near++
    else if (t === 1) mid++
  }
  // 상한을 넘으면 먼 쪽부터 한 단계씩 내린다
  // 정렬 대신 max 번째로 가까운 거리(quickselect, 평균 O(n))를 찾아 그보다 먼 차량만 내린다 — 5,000대에서 갱신마다 수천 개 정렬이
  // 갱신 시간의 큰 몫이었다(프로파일). 같은 거리가 경계에 여럿이면 앞 순서부터 max 대까지만 남긴다(결과는 정렬과 같음)
  const demote = (tier: 0 | 1, max: number, count: number) => {
    if (count <= max) return count
    const vals = new Float64Array(count)
    let c = 0
    for (let i = 0; i < n; i++) if (out[i] === tier) vals[c++] = d2[i]
    const cut = kth(vals, max - 1)
    let below = 0
    for (let i = 0; i < c; i++) if (vals[i] < cut) below++
    let keepEq = max - below
    for (let i = 0; i < n; i++) {
      if (out[i] !== tier) continue
      const d = d2[i]
      if (d < cut) continue
      if (d === cut && keepEq > 0) {
        keepEq--
        continue
      }
      out[i] = (tier + 1) as LodTier
    }
    return max
  }
  near = demote(0, cfg.nearMax, near)
  mid = 0
  for (let i = 0; i < n; i++) if (out[i] === 1) mid++
  mid = demote(1, cfg.midMax, mid)
  return { near, mid }
}

/** a 의 k 번째(0부터) 작은 값. a 순서를 바꾼다(quickselect — Hoare 분할, 평균 O(n)) */
function kth(a: Float64Array, k: number): number {
  let lo = 0
  let hi = a.length - 1
  while (lo < hi) {
    const pivot = a[(lo + hi) >> 1]
    let i = lo
    let j = hi
    while (i <= j) {
      while (a[i] < pivot) i++
      while (a[j] > pivot) j--
      if (i <= j) {
        const t = a[i]
        a[i] = a[j]
        a[j] = t
        i++
        j--
      }
    }
    if (k <= j) hi = j
    else if (k >= i) lo = i
    else return a[k]
  }
  return a[k]
}
