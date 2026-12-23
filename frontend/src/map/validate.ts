// /api/v1/map 응답을 런타임에 검사해 RailMap으로 돌려준다(DSH-514). 서버 · 프록시가 다른 걸 돌려줘도 화면이 엉뚱한 맵을
// 그리지 않게, 모양뿐 아니라 참조(링크 → 노드, 포트 → 링크, ZCU → 노드)와 번호 중복까지 본다.
// 런타임 import가 없어야 한다: frontend/scripts/check-map-contract.ts가 Node로 이 파일을 직접 실행한다.
import type {
  MapBay,
  MapBounds,
  MapEquipment,
  MapLink,
  MapNode,
  MapPort,
  MapSource,
  MapVehicleType,
  MapWarning,
  MapZcu,
  PortBasis,
  RailMap,
  ZcuRole,
} from './model.ts'

const SCHEMA_VERSION = 1
const ZCU_ROLES: readonly ZcuRole[] = ['stop', 'reset', 'none']
const PORT_BASES: readonly PortBasis[] = ['straight', 'curve-chord', 'clamped']

/** 응답이 계약과 다름. path는 `links[3].from` 같은 위치(값은 넣지 않는다 — 대외비). */
export class MapContractError extends Error {
  readonly path: string

  constructor(path: string, problem: string) {
    super(`맵 응답 형식 오류: ${path} ${problem}`)
    this.name = 'MapContractError'
    this.path = path
  }
}

type Obj = Record<string, unknown>

function obj(v: unknown, path: string): Obj {
  if (typeof v !== 'object' || v === null || Array.isArray(v)) throw new MapContractError(path, '객체가 아님')
  return v as Obj
}

function arr(v: unknown, path: string): unknown[] {
  if (!Array.isArray(v)) throw new MapContractError(path, '배열이 아님')
  return v
}

function num(v: unknown, path: string): number {
  if (typeof v !== 'number' || !Number.isFinite(v)) throw new MapContractError(path, '숫자가 아님')
  return v
}

function int(v: unknown, path: string): number {
  const n = num(v, path)
  if (!Number.isInteger(n)) throw new MapContractError(path, '정수가 아님')
  return n
}

function str(v: unknown, path: string): string {
  if (typeof v !== 'string') throw new MapContractError(path, '문자열이 아님')
  return v
}

function optStr(v: unknown, path: string): string | null {
  return v === null || v === undefined ? null : str(v, path)
}

function optNum(v: unknown, path: string): number | null {
  return v === null || v === undefined ? null : num(v, path)
}

function bool(v: unknown, path: string): boolean {
  if (typeof v !== 'boolean') throw new MapContractError(path, '참/거짓이 아님')
  return v
}

function oneOf<T extends string>(v: unknown, allowed: readonly T[], path: string): T {
  const s = str(v, path)
  if (!(allowed as readonly string[]).includes(s)) throw new MapContractError(path, `허용 값(${allowed.join(', ')})이 아님`)
  return s as T
}

function list<T>(v: unknown, path: string, item: (o: Obj, p: string) => T): T[] {
  return arr(v, path).map((x, i) => item(obj(x, `${path}[${i}]`), `${path}[${i}]`))
}

function bounds(v: unknown, path: string): MapBounds | null {
  if (v === null || v === undefined) return null
  const o = obj(v, path)
  const b = { minX: num(o.minX, `${path}.minX`), minY: num(o.minY, `${path}.minY`), maxX: num(o.maxX, `${path}.maxX`), maxY: num(o.maxY, `${path}.maxY`) }
  if (b.minX > b.maxX || b.minY > b.maxY) throw new MapContractError(path, '최소가 최대보다 큼')
  return b
}

function source(o: Obj, p: string): MapSource {
  return {
    format: str(o.format, `${p}.format`),
    converter: str(o.converter, `${p}.converter`),
    fileName: str(o.fileName, `${p}.fileName`),
    fileBytes: int(o.fileBytes, `${p}.fileBytes`),
    modifiedAt: str(o.modifiedAt, `${p}.modifiedAt`),
    sha256: str(o.sha256, `${p}.sha256`),
    loadedAt: str(o.loadedAt, `${p}.loadedAt`),
  }
}

const node = (o: Obj, p: string): MapNode => ({
  id: int(o.id, `${p}.id`),
  name: str(o.name, `${p}.name`),
  x: num(o.x, `${p}.x`),
  y: num(o.y, `${p}.y`),
  zcu: optStr(o.zcu, `${p}.zcu`),
  zcuRole: oneOf(o.zcuRole, ZCU_ROLES, `${p}.zcuRole`),
})

const link = (o: Obj, p: string): MapLink => {
  const length = int(o.length, `${p}.length`)
  if (length < 1) throw new MapContractError(`${p}.length`, '1보다 작음')
  return {
    id: int(o.id, `${p}.id`),
    name: str(o.name, `${p}.name`),
    from: int(o.from, `${p}.from`),
    to: int(o.to, `${p}.to`),
    bay: optStr(o.bay, `${p}.bay`),
    length,
    curve: bool(o.curve, `${p}.curve`),
  }
}

const bay = (o: Obj, p: string): MapBay => ({
  id: str(o.id, `${p}.id`),
  kind: str(o.kind, `${p}.kind`),
  neighbors: arr(o.neighbors, `${p}.neighbors`).map((x, i) => str(x, `${p}.neighbors[${i}]`)),
  bounds: bounds(o.bounds, `${p}.bounds`),
})

const equipment = (o: Obj, p: string): MapEquipment => ({
  id: str(o.id, `${p}.id`),
  toolGroup: optStr(o.toolGroup, `${p}.toolGroup`),
  bay: optStr(o.bay, `${p}.bay`),
  x: num(o.x, `${p}.x`),
  y: num(o.y, `${p}.y`),
  width: num(o.width, `${p}.width`),
  height: num(o.height, `${p}.height`),
})

const port = (o: Obj, p: string): MapPort => {
  const basis = oneOf(o.basis, PORT_BASES, `${p}.basis`)
  const estimated = bool(o.estimated, `${p}.estimated`)
  if (estimated !== (basis !== 'straight')) throw new MapContractError(`${p}.estimated`, 'basis와 맞지 않음')
  return {
    id: str(o.id, `${p}.id`),
    type: optStr(o.type, `${p}.type`),
    equipment: optStr(o.equipment, `${p}.equipment`),
    link: int(o.link, `${p}.link`),
    distance: num(o.distance, `${p}.distance`),
    x: num(o.x, `${p}.x`),
    y: num(o.y, `${p}.y`),
    basis,
    estimated,
  }
}

const ints = (v: unknown, p: string) => arr(v, p).map((x, i) => int(x, `${p}[${i}]`))

const zcu = (o: Obj, p: string): MapZcu => ({
  id: str(o.id, `${p}.id`),
  nodes: ints(o.nodes, `${p}.nodes`),
  stopNodes: ints(o.stopNodes, `${p}.stopNodes`),
  resetNodes: ints(o.resetNodes, `${p}.resetNodes`),
})

const vehicleType = (o: Obj, p: string): MapVehicleType => ({
  id: str(o.id, `${p}.id`),
  size: optNum(o.size, `${p}.size`),
  maxSpeed: optNum(o.maxSpeed, `${p}.maxSpeed`),
  acceleration: optNum(o.acceleration, `${p}.acceleration`),
  deceleration: optNum(o.deceleration, `${p}.deceleration`),
  minDistance: optNum(o.minDistance, `${p}.minDistance`),
})

const warning = (o: Obj, p: string): MapWarning => ({
  code: str(o.code, `${p}.code`),
  sheet: str(o.sheet, `${p}.sheet`),
  row: optNum(o.row, `${p}.row`),
  count: int(o.count, `${p}.count`),
  message: str(o.message, `${p}.message`),
})

function unique<T>(items: readonly T[], key: (t: T) => string | number, path: string): Set<string | number> {
  const seen = new Set<string | number>()
  items.forEach((t, i) => {
    const k = key(t)
    if (seen.has(k)) throw new MapContractError(`${path}[${i}].id`, '중복')
    seen.add(k)
  })
  return seen
}

/** 응답(JSON.parse 결과)을 검사해 RailMap으로. 어긋나면 MapContractError. */
export function parseRailMap(value: unknown): RailMap {
  const o = obj(value, '$')
  const version = int(o.schemaVersion, '$.schemaVersion')
  if (version !== SCHEMA_VERSION) throw new MapContractError('$.schemaVersion', `지원하지 않는 버전(지원: ${SCHEMA_VERSION})`)
  if (o.unit !== 'mm') throw new MapContractError('$.unit', 'mm가 아님')
  const idRules = obj(o.idRules, '$.idRules')

  const map: RailMap = {
    schemaVersion: version,
    unit: 'mm',
    source: source(obj(o.source, '$.source'), '$.source'),
    bounds: bounds(o.bounds, '$.bounds'),
    idRules: { node: str(idRules.node, '$.idRules.node'), link: str(idRules.link, '$.idRules.link') },
    nodes: list(o.nodes, '$.nodes', node),
    links: list(o.links, '$.links', link),
    bays: list(o.bays, '$.bays', bay),
    equipment: list(o.equipment, '$.equipment', equipment),
    ports: list(o.ports, '$.ports', port),
    zcus: list(o.zcus, '$.zcus', zcu),
    vehicleTypes: list(o.vehicleTypes, '$.vehicleTypes', vehicleType),
    assumptions: arr(o.assumptions, '$.assumptions').map((x, i) => str(x, `$.assumptions[${i}]`)),
    warnings: list(o.warnings, '$.warnings', warning),
  }

  if (map.nodes.length === 0) throw new MapContractError('$.nodes', '비어 있음')
  const nodeIds = unique(map.nodes, (n) => n.id, '$.nodes')
  const linkIds = unique(map.links, (l) => l.id, '$.links')
  unique(map.bays, (b) => b.id, '$.bays')
  unique(map.zcus, (z) => z.id, '$.zcus')
  map.links.forEach((l, i) => {
    if (!nodeIds.has(l.from)) throw new MapContractError(`$.links[${i}].from`, '없는 노드를 가리킴')
    if (!nodeIds.has(l.to)) throw new MapContractError(`$.links[${i}].to`, '없는 노드를 가리킴')
  })
  map.ports.forEach((p, i) => {
    if (!linkIds.has(p.link)) throw new MapContractError(`$.ports[${i}].link`, '없는 링크를 가리킴')
  })
  map.zcus.forEach((z, i) => {
    for (const key of ['nodes', 'stopNodes', 'resetNodes'] as const) {
      z[key].forEach((n, j) => {
        if (!nodeIds.has(n)) throw new MapContractError(`$.zcus[${i}].${key}[${j}]`, '없는 노드를 가리킴')
      })
    }
  })
  return map
}
