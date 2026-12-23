// DSH-526 로그 조회 개편 — 검색 조건 모델 · 검증 · 요청 만들기 · 필터 칩 · 결과 누적 · 장비별 묶기(화면 없는 순수 로직).
// 요청 필드는 지금 서버 계약(POST /api/v1/logs/search · /failures/search, DocumentedLogQuery)에 있는 것만 쓴다.
// 서버 검증과 같은 한도: device_ids ≤100 · loggers/groups ≤32 · levels ≤16 · types ≤100 · data ≤10 · 문자열 1~256자 ·
// node/alarm_code Int32 · 기간 0 초과 7일 이하 · limit 1~500. 빈 배열은 서버가 400으로 거절하므로 보내지 않는다.

import type { StoredLog } from '../../api.ts'
import type { LogSearchRequestDto, NoiseFilter } from '../../types/log-contract.ts'
import type { DataCondition, LogGroup, LogLevel, LoggerName, LogType, SearchCursor } from '../../types/log-row.ts'

export const PAGE_SIZE = 100
export const MAX_DEVICES = 100
export const MAX_TYPES = 100
export const MAX_DATA = 10
export const MAX_RANGE_MS = 7 * 24 * 3_600_000
const INT32_MIN = -2_147_483_648
const INT32_MAX = 2_147_483_647
/** 서버 LogQuery.DEVICE_ID와 같은 규칙 */
export const DEVICE_ID_PATTERN = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/
/** 서버 data path 규칙(허용 목록 검사는 서버가 한다) */
const DATA_PATH_PATTERN = /^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*$/

export type RangePreset = '5m' | '15m' | '30m' | '1h' | '3h' | '6h' | '12h' | '24h' | '3d' | '7d' | 'custom'
/** 조회 기간 슬라이더 칸(짧은 순, 마지막은 서버 상한 7일) */
export const RANGE_PRESETS: readonly { value: Exclude<RangePreset, 'custom'>; label: string; short: string; ms: number }[] = [
  { value: '5m', label: '최근 5분', short: '5분', ms: 5 * 60_000 },
  { value: '15m', label: '최근 15분', short: '15분', ms: 15 * 60_000 },
  { value: '30m', label: '최근 30분', short: '30분', ms: 30 * 60_000 },
  { value: '1h', label: '최근 1시간', short: '1시간', ms: 3_600_000 },
  { value: '3h', label: '최근 3시간', short: '3시간', ms: 3 * 3_600_000 },
  { value: '6h', label: '최근 6시간', short: '6시간', ms: 6 * 3_600_000 },
  { value: '12h', label: '최근 12시간', short: '12시간', ms: 12 * 3_600_000 },
  { value: '24h', label: '최근 24시간', short: '24시간', ms: 24 * 3_600_000 },
  { value: '3d', label: '최근 3일', short: '3일', ms: 3 * 24 * 3_600_000 },
  { value: '7d', label: '최근 7일', short: '7일', ms: 7 * 24 * 3_600_000 },
]

/**
 * 슬라이더 손잡이 자리(RANGE_PRESETS 칸 번호). 직접 설정이면 그 길이와 가장 가까운 칸(로그 눈금 기준) —
 * 직접 설정 중에도 손잡이가 엉뚱한 끝에 있지 않게. 길이를 모르면 1시간 칸
 */
export function presetIndex(d: Pick<SearchDraft, 'preset' | 'customFrom' | 'customTo'>): number {
  const fallback = RANGE_PRESETS.findIndex((p) => p.value === '1h')
  if (d.preset !== 'custom') {
    const i = RANGE_PRESETS.findIndex((p) => p.value === d.preset)
    return i < 0 ? fallback : i
  }
  const from = localInputToIso(d.customFrom)
  const to = localInputToIso(d.customTo)
  const ms = from && to ? Date.parse(to) - Date.parse(from) : NaN
  if (!(ms > 0)) return fallback
  let best = 0
  for (let i = 1; i < RANGE_PRESETS.length; i++) {
    if (Math.abs(Math.log(RANGE_PRESETS[i].ms / ms)) < Math.abs(Math.log(RANGE_PRESETS[best].ms / ms))) best = i
  }
  return best
}

export type Track = 'stored' | 'failed'
export type IdMatchKind = 'exact' | 'prefix'
export type DataValueKind = 'number' | 'string' | 'boolean'
export type DataOp = DataCondition['op']

/** data 조건 한 줄(입력 그대로). 요청을 만들 때 값 종류에 맞게 바꾼다 */
export interface DataRow {
  path: string
  op: DataOp
  kind: DataValueKind
  value: string
}

/** 화면에서 고치는 검색 조건(편집 중 값). 검색을 눌러야 적용된다 */
export interface SearchDraft {
  preset: RangePreset
  /** datetime-local 값(브라우저 시간대). preset이 custom일 때만 쓴다 */
  customFrom: string
  customTo: string
  devices: string[]
  levels: LogLevel[]
  text: string
  // ── 상세 검색 ──
  groups: LogGroup[]
  types: LogType[]
  loggers: LoggerName[]
  carrier: { value: string; match: IdMatchKind }
  port: { value: string; match: IdMatchKind }
  alarmCode: string
  method: string
  node: string
  message: string
  data: DataRow[]
  onlyErrors: boolean
  noise: NoiseFilter
  track: Track
}

/** 검색을 눌러 실제로 적용한 조건. 기간은 누른 시각 기준으로 고정한 UTC 값이다 */
export interface AppliedSearch {
  draft: SearchDraft
  fromIso: string
  toIso: string
}

export const EMPTY_DRAFT: SearchDraft = {
  preset: '1h', customFrom: '', customTo: '', devices: [], levels: [], text: '',
  groups: [], types: [], loggers: [], carrier: { value: '', match: 'exact' }, port: { value: '', match: 'exact' },
  alarmCode: '', method: '', node: '', message: '', data: [], onlyErrors: false,
  // 화면 기본은 반복 · 주기 숨김(BUF-304). 서버 기본(include)과 다르다
  noise: 'exclude', track: 'stored',
}

const two = (n: number) => String(n).padStart(2, '0')

/** 시각 → 브라우저 시간대 datetime-local 값(초 단위) */
export function toLocalInput(d: Date): string {
  return `${d.getFullYear()}-${two(d.getMonth() + 1)}-${two(d.getDate())}T${two(d.getHours())}:${two(d.getMinutes())}:${two(d.getSeconds())}`
}

/** datetime-local 값(브라우저 시간대) → UTC ISO(초 단위). 못 읽으면 null */
export function localInputToIso(value: string): string | null {
  if (!value) return null
  const d = new Date(value.length === 16 ? `${value}:00` : value)
  return Number.isNaN(d.getTime()) ? null : d.toISOString().replace('.000Z', 'Z')
}

/** 기간 계산. 프리셋은 now 기준(초 단위로 자름), 직접 입력은 입력값 그대로 */
export function resolveRange(d: SearchDraft, now: number): { fromIso: string; toIso: string } | null {
  if (d.preset !== 'custom') {
    const p = RANGE_PRESETS.find((x) => x.value === d.preset)
    if (!p) return null
    const to = Math.floor(now / 1000) * 1000
    const iso = (t: number) => new Date(t).toISOString().replace('.000Z', 'Z')
    return { fromIso: iso(to - p.ms), toIso: iso(to) }
  }
  const fromIso = localInputToIso(d.customFrom)
  const toIso = localInputToIso(d.customTo)
  return fromIso && toIso ? { fromIso, toIso } : null
}

const isInt32 = (s: string) => /^-?\d+$/.test(s.trim()) && Number(s) >= INT32_MIN && Number(s) <= INT32_MAX
const textOk = (s: string) => s.trim().length >= 1 && s.trim().length <= 256

/** data 조건 한 줄 → 서버 값. 잘못되면 이유 문자열 */
export function dataCondition(row: DataRow): DataCondition | string {
  const path = row.path.trim()
  if (!path || path.length > 128 || !DATA_PATH_PATTERN.test(path)) return `data 경로 '${path || '(빈 값)'}'는 영문 · 숫자 · _ · . 만 쓸 수 있어요`
  if (row.kind !== 'number' && row.op !== '=' && row.op !== '!=') return `data ${path}: 문자 · 참거짓 값은 = · != 만 쓸 수 있어요`
  if (row.kind === 'number') {
    const v = Number(row.value.trim())
    if (!row.value.trim() || !Number.isFinite(v) || Math.abs(v) > Number.MAX_SAFE_INTEGER) return `data ${path}: 숫자를 입력하세요`
    return { path, op: row.op, value: v }
  }
  if (row.kind === 'boolean') {
    if (row.value !== 'true' && row.value !== 'false') return `data ${path}: 참 · 거짓을 고르세요`
    return { path, op: row.op, value: row.value === 'true' }
  }
  if (!textOk(row.value)) return `data ${path}: 값은 1~256자예요`
  return { path, op: row.op, value: row.value.trim() }
}

/** 검색 전에 확인. 문제가 없으면 빈 배열 */
export function validateDraft(d: SearchDraft, now: number): string[] {
  const out: string[] = []
  const r = resolveRange(d, now)
  if (!r) out.push('시작 · 끝 시각을 모두 입력하세요.')
  else {
    const ms = Date.parse(r.toIso) - Date.parse(r.fromIso)
    if (ms <= 0) out.push('끝 시각은 시작 시각보다 늦어야 해요.')
    else if (ms > MAX_RANGE_MS) out.push('기간은 최대 7일이에요.')
  }
  if (d.devices.length > MAX_DEVICES) out.push(`장비는 최대 ${MAX_DEVICES}대까지 고를 수 있어요.`)
  const bad = d.devices.filter((id) => !DEVICE_ID_PATTERN.test(id))
  if (bad.length) out.push(`장비 ID 형식이 아니에요: ${bad.slice(0, 3).join(', ')}`)
  if (d.types.length > MAX_TYPES) out.push(`이벤트 유형은 최대 ${MAX_TYPES}개예요.`)
  for (const [label, v] of [['메시지 검색어', d.text], ['오류 문구', d.message], ['Method', d.method], ['Carrier ID', d.carrier.value], ['Port ID', d.port.value]] as const) {
    if (v.trim() && !textOk(v)) out.push(`${label}는 1~256자예요.`)
  }
  if (d.node.trim() && !isInt32(d.node)) out.push('Node는 정수로 입력하세요.')
  if (d.alarmCode.trim() && !isInt32(d.alarmCode)) out.push('Alarm Code는 정수로 입력하세요.')
  if (d.data.length > MAX_DATA) out.push(`data 조건은 최대 ${MAX_DATA}개예요.`)
  for (const row of d.data) {
    const c = dataCondition(row)
    if (typeof c === 'string') out.push(c)
  }
  return out
}

/** 적용한 조건 → 검색 요청. cursor가 있으면 다음 페이지 요청 */
export function buildSearchRequest(a: AppliedSearch, cursor?: SearchCursor | null): LogSearchRequestDto {
  const d = a.draft
  const data = d.data.map(dataCondition).filter((c): c is DataCondition => typeof c !== 'string')
  return {
    from: a.fromIso, to: a.toIso, limit: PAGE_SIZE,
    ...(d.devices.length ? { device_ids: [...d.devices] } : {}),
    ...(d.levels.length ? { levels: [...d.levels] } : {}),
    ...(d.text.trim() ? { text: d.text.trim() } : {}),
    ...(d.groups.length ? { groups: [...d.groups] } : {}),
    ...(d.types.length ? { types: [...d.types] } : {}),
    ...(d.loggers.length ? { loggers: [...d.loggers] } : {}),
    ...(d.carrier.value.trim() ? { carrier_id: { value: d.carrier.value.trim(), match: d.carrier.match } } : {}),
    ...(d.port.value.trim() ? { port_id: { value: d.port.value.trim(), match: d.port.match } } : {}),
    ...(d.alarmCode.trim() ? { alarm_code: Number(d.alarmCode.trim()) } : {}),
    ...(d.method.trim() ? { method: d.method.trim() } : {}),
    ...(d.node.trim() ? { node: Number(d.node.trim()) } : {}),
    ...(d.message.trim() ? { message: d.message.trim() } : {}),
    ...(data.length ? { data } : {}),
    ...(d.onlyErrors ? { only_errors: true } : {}),
    noise: d.noise,
    ...(cursor ? { cursor } : {}),
  }
}

// ---------------------------------------------------------------- 적용한 조건 칩

export interface FilterChip {
  key: string
  label: string
  /** 이 칩을 뺀 조건. null이면 뺄 수 없는 칩(기간 · 트랙) */
  without: SearchDraft | null
}

const NOISE_LABEL: Record<NoiseFilter, string> = { exclude: '반복·주기 숨김', include: '반복·주기 포함', only: '반복·주기만' }
const idLabel = (name: string, m: { value: string; match: IdMatchKind }) =>
  m.match === 'exact' ? `${name} = ${m.value.trim()}` : `${name} ${m.value.trim()}…(앞부분)`

/** 적용한 조건을 칩으로. 기본값(반복·주기 숨김 · 정상 적재)은 칩으로 만들지 않는다 */
export function chipsOf(a: AppliedSearch, rangeLabel: string): FilterChip[] {
  const d = a.draft
  const out: FilterChip[] = [{ key: 'range', label: rangeLabel, without: null }]
  if (d.track === 'failed') out.push({ key: 'track', label: '적재 실패 로그', without: { ...d, track: 'stored' } })
  for (const id of d.devices) out.push({ key: `dev:${id}`, label: `장비 ${id}`, without: { ...d, devices: d.devices.filter((x) => x !== id) } })
  for (const l of d.levels) out.push({ key: `lv:${l}`, label: `레벨 ${l}`, without: { ...d, levels: d.levels.filter((x) => x !== l) } })
  if (d.text.trim()) out.push({ key: 'text', label: `메시지 "${d.text.trim()}"`, without: { ...d, text: '' } })
  for (const g of d.groups) out.push({ key: `grp:${g}`, label: `그룹 ${g}`, without: { ...d, groups: d.groups.filter((x) => x !== g) } })
  for (const t of d.types) out.push({ key: `type:${t}`, label: `유형 ${t}`, without: { ...d, types: d.types.filter((x) => x !== t) } })
  for (const l of d.loggers) out.push({ key: `lg:${l}`, label: `Logger ${l}`, without: { ...d, loggers: d.loggers.filter((x) => x !== l) } })
  if (d.carrier.value.trim()) out.push({ key: 'carrier', label: idLabel('Carrier', d.carrier), without: { ...d, carrier: { ...d.carrier, value: '' } } })
  if (d.port.value.trim()) out.push({ key: 'port', label: idLabel('Port', d.port), without: { ...d, port: { ...d.port, value: '' } } })
  if (d.alarmCode.trim()) out.push({ key: 'alarm', label: `Alarm ${d.alarmCode.trim()}`, without: { ...d, alarmCode: '' } })
  if (d.method.trim()) out.push({ key: 'method', label: `Method ${d.method.trim()}`, without: { ...d, method: '' } })
  if (d.node.trim()) out.push({ key: 'node', label: `Node ${d.node.trim()}`, without: { ...d, node: '' } })
  if (d.message.trim()) out.push({ key: 'message', label: `오류 문구 "${d.message.trim()}"`, without: { ...d, message: '' } })
  d.data.forEach((r, i) => out.push({ key: `data:${i}`, label: `data ${r.path} ${r.op} ${r.value}`, without: { ...d, data: d.data.filter((_, j) => j !== i) } }))
  if (d.onlyErrors) out.push({ key: 'errors', label: '오류 로그만', without: { ...d, onlyErrors: false } })
  if (d.noise !== 'exclude') out.push({ key: 'noise', label: NOISE_LABEL[d.noise], without: { ...d, noise: 'exclude' } })
  return out
}

/** 편집 중 조건이 적용한 조건과 다른가(기간 프리셋은 프리셋 이름으로 비교) */
export function draftChanged(draft: SearchDraft, applied: AppliedSearch | null): boolean {
  if (!applied) return false
  return JSON.stringify(draft) !== JSON.stringify(applied.draft)
}

/** 상세 검색에서 고른 조건 수(열기 버튼 배지) */
export function advancedCount(d: SearchDraft): number {
  return d.groups.length + d.types.length + d.loggers.length + (d.carrier.value.trim() ? 1 : 0) + (d.port.value.trim() ? 1 : 0)
    + (d.alarmCode.trim() ? 1 : 0) + (d.method.trim() ? 1 : 0) + (d.node.trim() ? 1 : 0) + (d.message.trim() ? 1 : 0)
    + d.data.length + (d.onlyErrors ? 1 : 0) + (d.noise !== 'exclude' ? 1 : 0) + (d.track === 'failed' ? 1 : 0)
}

// ---------------------------------------------------------------- 결과 누적 · 장비별 묶기

export const rowKey = (r: Pick<StoredLog, 'deviceId' | 'source' | 'offset'>) => `${r.deviceId}|${r.source}|${r.offset}`

/** 다음 페이지를 뒤에 붙인다. 이미 있는 줄(같은 identity)은 다시 넣지 않는다(서버 정렬 순서 유지) */
export function appendRows(current: readonly StoredLog[], next: readonly StoredLog[]): { rows: StoredLog[]; duplicates: number } {
  const seen = new Set(current.map(rowKey))
  const rows = [...current]
  let duplicates = 0
  for (const r of next) {
    const k = rowKey(r)
    if (seen.has(k)) { duplicates++; continue }
    seen.add(k)
    rows.push(r)
  }
  return { rows, duplicates }
}

export const isErrorRow = (r: StoredLog) => r.canonical.is_error === 1

export interface DeviceGroup {
  deviceId: string
  /** 불러온 목록 안의 줄(최신순) */
  rows: StoredLog[]
  /** 불러온 목록 안에서 이 장비가 처음 나온 위치(최신순 정렬 기준) */
  firstIndex: number
}

export type DeviceSort = 'recent' | 'id' | 'errors'

/** 불러온 줄을 장비별로 묶는다. 정렬: recent = 불러온 목록에서 최근 로그가 있는 순, id = 장비 ID 순.
 *  errors = 집계 결과(전체 범위 오류 수) 순 — 집계가 없으면 recent로 둔다. 집계에 있지만 아직 불러온 줄이 없는 장비는 rows가 빈 묶음 */
export function groupByDevice(rows: readonly StoredLog[], sort: DeviceSort, statsOrder: readonly string[] | null): DeviceGroup[] {
  const map = new Map<string, DeviceGroup>()
  rows.forEach((r, i) => {
    const g = map.get(r.deviceId)
    if (g) g.rows.push(r)
    else map.set(r.deviceId, { deviceId: r.deviceId, rows: [r], firstIndex: i })
  })
  if (sort === 'errors' && statsOrder) {
    const out: DeviceGroup[] = statsOrder.map((id) => map.get(id) ?? { deviceId: id, rows: [], firstIndex: Number.MAX_SAFE_INTEGER })
    const inStats = new Set(statsOrder)
    // 집계에 없는 장비(집계 뒤에 새로 들어온 줄 등)는 뒤에 최근 순으로
    for (const g of [...map.values()].sort((a, b) => a.firstIndex - b.firstIndex)) if (!inStats.has(g.deviceId)) out.push(g)
    return out
  }
  const list = [...map.values()]
  return sort === 'id' ? list.sort((a, b) => a.deviceId.localeCompare(b.deviceId, undefined, { numeric: true })) : list.sort((a, b) => a.firstIndex - b.firstIndex)
}

// ---------------------------------------------------------------- 결과 정렬(불러온 줄만 — 다시 조회하지 않는다)

export type RowSort = 'newest' | 'oldest' | 'device' | 'level'

export const ROW_SORT_OPTIONS: readonly { value: RowSort; label: string }[] = [
  { value: 'newest', label: '최신순' },
  { value: 'oldest', label: '오래된 순' },
  { value: 'device', label: '장비 ID 순' },
  { value: 'level', label: '레벨 높은 순' },
]

const LEVEL_RANK: Record<string, number> = { FATAL: 0, ERROR: 1, WARN: 2, INFO: 3, DEBUG: 4 }
const levelRank = (r: StoredLog) => LEVEL_RANK[r.level.toUpperCase()] ?? 5
const byTime = (a: StoredLog, b: StoredLog) => (a.eventTime < b.eventTime ? -1 : a.eventTime > b.eventTime ? 1 : 0)

/**
 * 불러온 줄 정렬. 서버는 최신순으로 준다(newest 는 그대로). 같은 값이면 최신순 —
 * device: 장비 ID(번호 순), level: FATAL → ERROR → WARN → INFO → DEBUG
 */
export function sortRows(rows: readonly StoredLog[], sort: RowSort): StoredLog[] {
  const out = [...rows]
  if (sort === 'newest') return out
  if (sort === 'oldest') return out.sort(byTime)
  if (sort === 'device') return out.sort((a, b) => a.deviceId.localeCompare(b.deviceId, undefined, { numeric: true }) || byTime(b, a))
  return out.sort((a, b) => levelRank(a) - levelRank(b) || byTime(b, a))
}
