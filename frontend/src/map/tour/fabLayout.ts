// DSH-531 3D 견학 — 클린룸 꾸밈(fabDecor.ts)의 자리 계산. 순수 모듈(three.js · DOM 없음) — Node 시험 scripts/check-tour-fab.ts 가 쓴다.
// 단위: 장면 m(+Y 위, 바닥 = XZ). 모두 맵에서 정해지는 값(같은 맵 → 같은 결과, 난수 없음).

export interface Rect {
  minX: number
  maxX: number
  minZ: number
  maxZ: number
}

/** 문자열 → 32비트 해시(FNV-1a). 장비 id 로 모양을 고르는 데 쓴다 */
export function hashId(s: string): number {
  let h = 2166136261
  for (let i = 0; i < s.length; i++) {
    h ^= s.charCodeAt(i)
    h = Math.imul(h, 16777619)
  }
  return h >>> 0
}

export type ToolKind = 'process' | 'litho' | 'stocker'

export interface ToolVariant {
  kind: ToolKind
  /** 몸체 색 번호(0 ~ 4) — 같은 장비 그룹은 같은 색 */
  shade: number
  /** 표시등: 0 = 초록(가동) · 1 = 노랑(대기) · 2 = 빨강(정지). 대부분 초록 */
  light: 0 | 1 | 2
  /** 표지판 색 번호(0 ~ 3) — 장비 그룹에 따라 */
  accent: number
  /** 지붕 위 부속 상자 */
  topUnit: boolean
  /** 천장으로 올라가는 배기 덕트 */
  duct: boolean
  /** EFEM 깊이 · 높이를 조금씩 다르게(0 ~ 4) — 옆 장비와 면이 겹쳐 깜빡이지 않게 */
  trim: number
}

/** 장비 id · 그룹으로 정하는 모양(같은 입력 → 같은 결과) */
export function toolVariant(id: string, toolGroup?: string | null): ToolVariant {
  const g = toolGroup ?? ''
  const h = hashId(id)
  const hg = hashId(g)
  const kind: ToolKind = /stock/i.test(g) || /^stock/i.test(id) ? 'stocker' : /^lith/i.test(g) || /^lith/i.test(id) ? 'litho' : 'process'
  const l = (h >>> 4) % 20
  return {
    kind,
    shade: hg % 5,
    light: l === 0 ? 2 : l <= 3 ? 1 : 0,
    accent: (hg >>> 8) % 4,
    topUnit: ((h >>> 10) & 1) === 1,
    duct: (h >>> 12) % 3 === 0,
    trim: (h >>> 16) % 5,
  }
}

export interface ToolFront {
  /** 앞 방향(장면 XZ, 축에 맞춘 단위 벡터) — 포트(레일) 쪽 */
  ux: number
  uz: number
  /** 장비 절반 크기: 앞 방향 · 옆 방향 */
  half: number
  halfLat: number
  /** 장비 중심에서 포트 줄까지(앞 방향) */
  portDist: number
  /** 포트의 옆 방향 자리(중심 기준, 옆 방향 = (−uz, ux)), 작은 값부터 */
  lats: number[]
}

/** 장비의 앞(포트가 있는 쪽)과 포트 자리. 포트가 없으면 null */
export function toolFront(cx: number, cz: number, halfX: number, halfZ: number, ports: readonly { x: number; z: number }[]): ToolFront | null {
  if (ports.length === 0) return null
  let mx = 0
  let mz = 0
  for (const p of ports) {
    mx += p.x - cx
    mz += p.z - cz
  }
  mx /= ports.length
  mz /= ports.length
  const alongX = Math.abs(mx) >= Math.abs(mz)
  const ux = alongX ? (mx >= 0 ? 1 : -1) : 0
  const uz = alongX ? 0 : mz >= 0 ? 1 : -1
  const lats = ports.map((p) => (p.x - cx) * -uz + (p.z - cz) * ux).sort((a, b) => a - b)
  return { ux, uz, half: alongX ? halfX : halfZ, halfLat: alongX ? halfZ : halfX, portDist: Math.abs(alongX ? mx : mz), lats }
}

/** 범위를 가운데는 그대로 두고 moduleM 의 배수 크기로 넓힌다(천장 격자 · 벽이 칸 경계에 맞게). nx · nz = 칸 수 */
export function snapGrid(r: Rect, moduleM: number): { rect: Rect; nx: number; nz: number } {
  const nx = Math.max(1, Math.ceil((r.maxX - r.minX) / moduleM - 1e-9))
  const nz = Math.max(1, Math.ceil((r.maxZ - r.minZ) / moduleM - 1e-9))
  const cx = (r.minX + r.maxX) / 2
  const cz = (r.minZ + r.maxZ) / 2
  return { rect: { minX: cx - (nx * moduleM) / 2, maxX: cx + (nx * moduleM) / 2, minZ: cz - (nz * moduleM) / 2, maxZ: cz + (nz * moduleM) / 2 }, nx, nz }
}

/** [min, max] 안에 pitch 간격으로 놓는 줄(양 끝에서 같은 거리 — 반 칸 이상 띄운다) */
export function gridLines(min: number, max: number, pitch: number): number[] {
  const n = Math.floor((max - min) / pitch)
  if (n <= 0) return []
  const start = min + (max - min - n * pitch) / 2 + pitch / 2
  return Array.from({ length: n }, (_, i) => start + i * pitch)
}

/** 기둥을 옮겨 볼 거리(m) 순서 — 격자 자리가 막혀 있으면 가까운 쪽부터 */
const NUDGE = [0, 1.5, -1.5, 3, -3, 4.5, -4.5, 6, -6]

/**
 * 기둥 자리: 범위 안 격자(pitchX × pitchZ). 격자 자리가 막혀 있으면(레일 · 장비) X 로, 그다음 Z 로 조금 옮긴 빈 자리. 없으면 그 기둥은 뺀다.
 * 결과 [x, z]*
 */
export function columnSpots(r: Rect, pitchX: number, pitchZ: number, blocked: (x: number, z: number) => boolean): number[] {
  const out: number[] = []
  for (const z of gridLines(r.minZ, r.maxZ, pitchZ)) {
    for (const x of gridLines(r.minX, r.maxX, pitchX)) {
      search: for (const dz of NUDGE.slice(0, 5)) {
        for (const dx of NUDGE) {
          if (blocked(x + dx, z + dz)) continue
          out.push(x + dx, z + dz)
          break search
        }
      }
    }
  }
  return out
}

/** 바닥을 칸(cellM)으로 나눈 점유 표 — 레일 · 장비가 있는 칸 */
export class Occupancy {
  readonly nx: number
  readonly nz: number
  private readonly cells: Uint8Array
  private readonly r: Rect
  private readonly cellM: number

  constructor(r: Rect, cellM: number) {
    this.r = r
    this.cellM = cellM
    this.nx = Math.max(1, Math.ceil((r.maxX - r.minX) / cellM))
    this.nz = Math.max(1, Math.ceil((r.maxZ - r.minZ) / cellM))
    this.cells = new Uint8Array(this.nx * this.nz)
  }

  private col(x: number) {
    return Math.floor((x - this.r.minX) / this.cellM)
  }

  private row(z: number) {
    return Math.floor((z - this.r.minZ) / this.cellM)
  }

  markRect(q: Rect) {
    const i0 = Math.max(0, this.col(q.minX))
    const i1 = Math.min(this.nx - 1, this.col(q.maxX))
    const j0 = Math.max(0, this.row(q.minZ))
    const j1 = Math.min(this.nz - 1, this.row(q.maxZ))
    for (let j = j0; j <= j1; j++) this.cells.fill(1, j * this.nx + i0, j * this.nx + i1 + 1)
  }

  markPoint(x: number, z: number) {
    const i = this.col(x)
    const j = this.row(z)
    if (i >= 0 && i < this.nx && j >= 0 && j < this.nz) this.cells[j * this.nx + i] = 1
  }

  /** (x, z) 에서 r(m) 안(정사각형)에 점유 칸이 있는지. 범위 밖은 비어 있다 */
  blocked(x: number, z: number, r = 0): boolean {
    const i0 = Math.max(0, this.col(x - r))
    const i1 = Math.min(this.nx - 1, this.col(x + r))
    const j0 = Math.max(0, this.row(z - r))
    const j1 = Math.min(this.nz - 1, this.row(z + r))
    for (let j = j0; j <= j1; j++) for (let i = i0; i <= i1; i++) if (this.cells[j * this.nx + i]) return true
    return false
  }
}

/** 레일 자리 종류: 0 = 천장 걸이(행거) · 1 = 레일 이음 */
export const SPOT_HANGER = 0
export const SPOT_JOINT = 1
/** railSpots 한 자리의 숫자 수: x · y · z · 방향 x · 방향 z · 종류 */
export const SPOT_STRIDE = 6

/**
 * 레일 경로 한 개(점 [x, y, z]* · 누적 길이)에 걸이와 이음 자리를 놓는다: 경로를 everyM 에 가까운 같은 길이 n 토막으로 나눠
 * 토막 시작마다 이음, 토막 가운데마다 걸이. 아주 짧은 경로(minM 미만)는 시작 이음만. out 에 SPOT_STRIDE 씩 붙인다
 */
export function railSpots(pts: ArrayLike<number>, cum: ArrayLike<number>, everyM: number, out: number[], minM = 0.8): void {
  const total = cum[cum.length - 1]
  if (!(total > 0)) return
  const n = total < minM ? 1 : Math.max(1, Math.round(total / everyM))
  let seg = 1
  const put = (s: number, kind: number) => {
    while (seg < cum.length - 1 && cum[seg] < s) seg++
    const s0 = cum[seg - 1]
    const len = cum[seg] - s0
    const t = len > 0 ? (s - s0) / len : 0
    const a = (seg - 1) * 3
    const b = seg * 3
    const dx = pts[b] - pts[a]
    const dz = pts[b + 2] - pts[a + 2]
    const d = Math.hypot(dx, dz)
    out.push(pts[a] + dx * t, pts[a + 1] + (pts[b + 1] - pts[a + 1]) * t, pts[a + 2] + dz * t, d > 0 ? dx / d : 1, d > 0 ? dz / d : 0, kind)
  }
  for (let k = 0; k < n; k++) {
    put((k * total) / n, SPOT_JOINT)
    if (total >= minM) put(((k + 0.5) * total) / n, SPOT_HANGER)
  }
}

const overlaps = (a: Rect, b: Rect) => a.minX <= b.maxX && b.minX <= a.maxX && a.minZ <= b.maxZ && b.minZ <= a.maxZ

/** 겹치는 사각형끼리 합친다(합친 범위) — 남은 사각형은 서로 겹치지 않는다 */
export function mergeRects(rects: readonly Rect[]): Rect[] {
  const out = rects.map((r) => ({ ...r }))
  for (let merged = true; merged; ) {
    merged = false
    outer: for (let i = 0; i < out.length; i++) {
      for (let j = i + 1; j < out.length; j++) {
        if (!overlaps(out[i], out[j])) continue
        const a = out[i]
        const b = out[j]
        out[i] = { minX: Math.min(a.minX, b.minX), maxX: Math.max(a.maxX, b.maxX), minZ: Math.min(a.minZ, b.minZ), maxZ: Math.max(a.maxZ, b.maxZ) }
        out.splice(j, 1)
        merged = true
        break outer
      }
    }
  }
  return out
}

/**
 * 노광(리소) 구역: 베이 범위마다 그 안 장비 중 노광 장비 비율이 minFrac 이상(장비 minTools 대 이상)이면 노광 베이.
 * 겹치는 노광 베이는 한 구역으로 합친다. 장비가 여러 베이 범위에 들면 각각에 센다
 */
export function lithoZones(bays: readonly Rect[], tools: readonly { x: number; z: number; litho: boolean }[], minFrac = 0.6, minTools = 4): Rect[] {
  const picked: Rect[] = []
  for (const b of bays) {
    let all = 0
    let litho = 0
    for (const t of tools) {
      if (t.x < b.minX || t.x > b.maxX || t.z < b.minZ || t.z > b.maxZ) continue
      all++
      if (t.litho) litho++
    }
    if (all >= minTools && litho / all >= minFrac) picked.push(b)
  }
  return mergeRects(picked)
}

/** 점에서 사각형까지 거리의 제곱(안이면 0) */
export function rectDist2(r: Rect, x: number, z: number): number {
  const dx = x < r.minX ? r.minX - x : x > r.maxX ? x - r.maxX : 0
  const dz = z < r.minZ ? r.minZ - z : z > r.maxZ ? z - r.maxZ : 0
  return dx * dx + dz * dz
}

/** 장비 줄(같은 쪽을 보고 나란히 선 장비들) — 뒤쪽이 서비스 체이스(유지보수 통로) */
export interface ToolRow {
  /** 앞 방향(축에 맞춘 단위 벡터). 옆 방향 = (−uz, ux) */
  ux: number
  uz: number
  /** 체이스 벽 자리(앞 방향 좌표): 줄에서 가장 깊은 장비 뒷면에서 insetM 만큼 안(장비가 벽을 뚫고 나온 모양) */
  wallU: number
  /** 줄의 옆 방향 범위(장비 가장자리) */
  lo: number
  hi: number
  /** 줄에 든 장비 번호(입력 순서 기준), 옆 방향 순 */
  members: number[]
}

/** 장면 (x, z) → 줄 좌표 [앞 방향, 옆 방향] 과 그 반대 */
export const rowCoord = (ux: number, uz: number, x: number, z: number): [number, number] => [x * ux + z * uz, -x * uz + z * ux]
export const rowPoint = (ux: number, uz: number, u: number, lat: number): [number, number] => [ux * u - uz * lat, uz * u + ux * lat]

/**
 * 장비를 줄로 묶는다: 앞 방향이 같고 앞 방향 좌표가 같은(snapM 칸) 장비끼리, 옆 방향으로 gapM 넘게 떨어지면 다른 줄.
 * 장비 한 대뿐인 줄은 뺀다(벽을 세울 줄이 아니다)
 */
export function toolRows(
  tools: readonly { x: number; z: number; ux: number; uz: number; half: number; halfLat: number }[],
  gapM = 12,
  insetM = 0.4,
  snapM = 1,
): ToolRow[] {
  const groups = new Map<string, number[]>()
  tools.forEach((t, i) => {
    const [u] = rowCoord(t.ux, t.uz, t.x, t.z)
    const key = `${t.ux},${t.uz},${Math.round(u / snapM)}`
    const g = groups.get(key)
    if (g) g.push(i)
    else groups.set(key, [i])
  })
  const rows: ToolRow[] = []
  for (const g of groups.values()) {
    const lat = (i: number) => rowCoord(tools[i].ux, tools[i].uz, tools[i].x, tools[i].z)[1]
    g.sort((a, b) => lat(a) - lat(b))
    let start = 0
    for (let k = 1; k <= g.length; k++) {
      if (k < g.length && lat(g[k]) - tools[g[k]].halfLat - (lat(g[k - 1]) + tools[g[k - 1]].halfLat) <= gapM) continue
      const members = g.slice(start, k)
      start = k
      if (members.length < 2) continue
      const t0 = tools[members[0]]
      let back = Infinity
      for (const i of members) back = Math.min(back, rowCoord(t0.ux, t0.uz, tools[i].x, tools[i].z)[0] - tools[i].half)
      const last = members[members.length - 1]
      rows.push({ ux: t0.ux, uz: t0.uz, wallU: back + insetM, lo: lat(members[0]) - t0.halfLat, hi: lat(last) + tools[last].halfLat, members })
    }
  }
  return rows
}

/** [lo, hi] 를 step 마다 살펴 막히지 않은 구간 [a, b]* 만 남긴다(minLen 보다 짧은 구간은 버림) */
export function clearRuns(lo: number, hi: number, step: number, blocked: (s: number) => boolean, minLen: number): [number, number][] {
  const out: [number, number][] = []
  let from: number | null = null
  let prev = lo
  for (let s = lo; ; s += step) {
    const at = Math.min(s, hi)
    const b = blocked(at)
    if (!b && from === null) from = at
    if (b && from !== null) {
      if (prev - from >= minLen) out.push([from, prev])
      from = null
    }
    prev = at
    if (at >= hi) break
  }
  if (from !== null && hi - from >= minLen) out.push([from, hi])
  return out
}

/** (x, z) 에서 (dx, dz) 방향으로 막히기 전까지 갈 수 있는 거리(step 마다, maxM 까지) */
export function freeSpan(x: number, z: number, dx: number, dz: number, maxM: number, step: number, blocked: (x: number, z: number) => boolean): number {
  let d = 0
  while (d + step <= maxM && !blocked(x + dx * (d + step), z + dz * (d + step))) d += step
  return d
}

/**
 * 빈 바닥 채움 자리: 범위를 insetM 만큼 줄인 안쪽 격자(pitch)에서 free 인 칸. 결과 [x, z, i, j]*(i · j = 격자 번호 — 물건 종류를 고르는 데 쓴다)
 */
export function fillerSpots(r: Rect, pitch: number, insetM: number, free: (x: number, z: number) => boolean): number[] {
  const out: number[] = []
  const xs = gridLines(r.minX + insetM, r.maxX - insetM, pitch)
  const zs = gridLines(r.minZ + insetM, r.maxZ - insetM, pitch)
  zs.forEach((z, j) => xs.forEach((x, i) => free(x, z) && out.push(x, z, i, j)))
  return out
}

/** 벽 설비 자리: 네 벽을 따라 pitch 간격(모서리에서 cornerM 띄움). 결과 [x, z, 안쪽 방향 x, 안쪽 방향 z, 번호]* — 자리는 벽 면 위 */
export function wallFixtures(r: Rect, pitch: number, cornerM: number): number[] {
  const out: number[] = []
  let n = 0
  for (const x of gridLines(r.minX + cornerM, r.maxX - cornerM, pitch)) out.push(x, r.minZ, 0, 1, n++)
  for (const x of gridLines(r.minX + cornerM, r.maxX - cornerM, pitch)) out.push(x, r.maxZ, 0, -1, n++)
  for (const z of gridLines(r.minZ + cornerM, r.maxZ - cornerM, pitch)) out.push(r.minX, z, 1, 0, n++)
  for (const z of gridLines(r.minZ + cornerM, r.maxZ - cornerM, pitch)) out.push(r.maxX, z, -1, 0, n++)
  return out
}

/** 격자 번호 두 개 → 해시(물건 종류 고르기) */
export function hash2(i: number, j: number): number {
  let h = Math.imul(i + 0x9e3779b9, 0x85ebca6b) ^ Math.imul(j + 0x165667b1, 0xc2b2ae35)
  h ^= h >>> 15
  h = Math.imul(h, 0x2c1b3c6d)
  h ^= h >>> 13
  return h >>> 0
}
/** 묶음(청크) 격자: 범위를 cellM 칸으로 나눈 칸 수 */
export function chunkGrid(r: Rect, cellM: number): { nx: number; nz: number } {
  return { nx: Math.max(1, Math.ceil((r.maxX - r.minX) / cellM - 1e-9)), nz: Math.max(1, Math.ceil((r.maxZ - r.minZ) / cellM - 1e-9)) }
}

/** (x, z) 가 드는 묶음 번호(범위 밖은 가장자리 칸) */
export function chunkIndex(r: Rect, cellM: number, x: number, z: number): number {
  const { nx, nz } = chunkGrid(r, cellM)
  const i = Math.min(nx - 1, Math.max(0, Math.floor((x - r.minX) / cellM)))
  const j = Math.min(nz - 1, Math.max(0, Math.floor((z - r.minZ) / cellM)))
  return j * nx + i
}

/** 구(중심 · 반지름)가 카메라에서 far(m) 안에 조금이라도 드는지 — 안개 밖 묶음은 그리지 않는다 */
export function sphereInRange(cx: number, cy: number, cz: number, radius: number, camX: number, camY: number, camZ: number, far: number): boolean {
  const reach = far + radius
  const dx = cx - camX
  const dy = cy - camY
  const dz = cz - camZ
  return dx * dx + dy * dy + dz * dz <= reach * reach
}