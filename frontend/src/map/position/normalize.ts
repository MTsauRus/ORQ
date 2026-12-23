// 로그 한 줄 → 위치 계산용 이벤트(DSH-514). 출처(시뮬레이터 JSONL 파일 · 조회 API의 StoredLog)와 상관없이 같은 모양으로 바꾼다.
// 어떤 값이 관측이고 어떤 값이 명령인지는 여기서 정한다(result.md §8 표). Vite 개발 서버 플러그인(Node)도 이 파일을 쓴다(런타임 import 는 이름 표뿐).

import { eventName, logField } from '../../schema/names.ts'

/** 관측(위치): 차량이 그 시각에 그 자리에 있었음 */
export type ObservedEvent =
  /** COM/UNIT_REPORT — 차량 상태 송신. cur = 마지막으로 지난 노드, remain = 다음 노드까지 남은 거리(mm), vel = 속도(mm/s) */
  | { k: 'status'; cur: number; next: number | null; dest: number | null; vel: number | null; remain: number | null }
  /** MOT/GATE_CHECK through — 링크 from → to를 지나 to에 닿음 */
  | { k: 'through'; link: number; from: number; to: number }
  /** MOT/REACHED — 목적 노드 도착 */
  | { k: 'arrival'; node: number }
  /** SEQ/LOCATE 끝(기동 때 위치 확인) — 그 노드에 있음 */
  | { k: 'at-node'; node: number; via: 'find-node' }

/**
 * 관측(상태): 차량 상태는 말하지만 위치는 아니다.
 * 통과 대기 · 허가의 node는 '앞으로 지날 노드'라 차량이 아직 그 앞에 있을 수 있다. 일시정지 노드도 같다.
 */
export type StateEvent =
  /** MOT/GATE_CHECK blocked — node 통과 허가를 기다림(by: zcu · ocs, holder: 구간을 잡은 차량) */
  | { k: 'pass-wait'; link: number; node: number; by: string; holder: string | null; zcu: string | null }
  /** MOT/GATE_CHECK approved — node 통과 허가 */
  | { k: 'pass-ok'; link: number; node: number; waitMs: number | null }
  /** MOT/HALT 시작 · 끝(센서 정지 등) */
  | { k: 'pause'; phase: 'start' | 'end'; reason: string | null }

/** 명령: 가라는 지시. 실제 위치로 쓰지 않는다 */
export type CommandEvent =
  /** MOT/MOVE_ORDER — 링크 from → to 주행 명령(같은 명령이 두 번 올 수 있다) */
  | { k: 'go'; from: number; to: number; stop: number | null }
  /** MOT/ROUTE_PLAN search · full — 계획 경로(노드 순서) */
  | { k: 'path'; nodes: number[] }

export type PositionEventBody = ObservedEvent | StateEvent | CommandEvent | { k: 'heard' }

/** v = 차량 ID, t = UTC ms, src = 파일 종류(SIDEA · SIDEB …), seq = 입력 순서(같은 시각 정렬용) */
export type PositionEvent = PositionEventBody & { v: string; t: number; src: string; seq: number }

export interface RawRecord {
  vehicleId: string
  /** 파일 종류(log_type) — SIDEA · SIDEB · MAIN_A … */
  logType: string
  /** UTC ISO 8601 */
  time: string
  grp: string
  ev: string
  data: Record<string, unknown> | null
}

export type NormalizeResult = { ok: true; body: PositionEventBody | null } | { ok: false; reason: string }

const int = (v: unknown): number | null => (typeof v === 'number' && Number.isInteger(v) && v > 0 ? v : null)
const num = (v: unknown): number | null => (typeof v === 'number' && Number.isFinite(v) ? v : null)
const str = (v: unknown): string | null => (typeof v === 'string' && v !== '' ? v : null)

function need<T>(v: T | null, field: string): T {
  if (v === null) throw new Error(field)
  return v
}

/**
 * 위치와 관련 없는 이벤트는 body null(정상). 관련 이벤트인데 필요한 필드가 없거나 형식이 틀리면 ok false(이유 = 필드 이름).
 * 시각 해석은 호출한 쪽(toEvent)이 한다.
 */
export function normalizeRecord(r: RawRecord): NormalizeResult {
  const d = r.data ?? {}
  // 로그의 필드 · 이벤트 이름은 이름 표를 거쳐 읽는다(schema/names.ts)
  const f = (name: string): unknown => d[logField(name)]
  const key = `${r.grp}/${eventName(r.grp, r.ev)}`
  try {
    switch (key) {
      case 'COM/UNIT_REPORT': {
        const cur = int(f('at_point'))
        if (cur === null) return { ok: true, body: { k: 'heard' } }
        return { ok: true, body: { k: 'status', cur, next: int(f('ahead_point')), dest: int(f('goal_point')), vel: num(f('vel')), remain: num(f('gap_mm')) } }
      }
      case 'MOT/GATE_CHECK': {
        const pc = f('gate')
        const link = need(int(f('edge_id')), 'edge_id')
        if (pc === 'through') return { ok: true, body: { k: 'through', link, from: need(int(f('src_point')), 'src_point'), to: need(int(f('dst_point')), 'dst_point') } }
        if (pc === 'blocked') {
          return { ok: true, body: { k: 'pass-wait', link, node: need(int(f('node')), 'node'), by: str(f('by')) ?? 'unknown', holder: str(f('holder')), zcu: str(f('zcu')) } }
        }
        if (pc === 'approved') return { ok: true, body: { k: 'pass-ok', link, node: need(int(f('node')), 'node'), waitMs: num(f('held_ms')) } }
        return { ok: true, body: { k: 'heard' } }
      }
      case 'MOT/REACHED':
        return { ok: true, body: { k: 'arrival', node: need(int(f('node')), 'node') } }
      case 'SEQ/LOCATE': {
        const node = int(f('node'))
        return { ok: true, body: f('phase') === 'end' && f('result') === 'ok' && node !== null ? { k: 'at-node', node, via: 'find-node' } : { k: 'heard' } }
      }
      case 'MOT/HALT': {
        const phase = f('phase')
        if (phase !== 'start' && phase !== 'end') return { ok: false, reason: 'phase' }
        return { ok: true, body: { k: 'pause', phase, reason: str(f('reason')) } }
      }
      case 'MOT/MOVE_ORDER':
        return { ok: true, body: { k: 'go', from: need(int(f('src_point')), 'src_point'), to: need(int(f('dst_point')), 'dst_point'), stop: int(f('halt_point')) } }
      case 'MOT/ROUTE_PLAN': {
        const path = f('path')
        if (!Array.isArray(path)) return { ok: true, body: { k: 'heard' } }
        const nodes = path.map(int)
        if (nodes.some((n) => n === null) || nodes.length < 2) return { ok: false, reason: 'path' }
        return { ok: true, body: { k: 'path', nodes: nodes as number[] } }
      }
      default:
        return { ok: true, body: null }
    }
  } catch (e) {
    return { ok: false, reason: e instanceof Error ? e.message : 'invalid' }
  }
}

/** 시각까지 해석한 이벤트. 시각을 읽을 수 없으면 null. */
export function toEvent(r: RawRecord, body: PositionEventBody, seq: number): PositionEvent | null {
  const t = Date.parse(r.time)
  if (!Number.isFinite(t)) return null
  return { ...body, v: r.vehicleId, t, src: r.logType, seq }
}

/** 출처 · 입력 순서를 뺀 내용 키(같은 시각 안에서 완전히 같은 이벤트 찾기). JSON 직렬화보다 훨씬 싸다. */
function contentKey(e: PositionEvent): string {
  switch (e.k) {
    case 'status':
      return `s|${e.v}|${e.cur}|${e.next}|${e.dest}|${e.vel}|${e.remain}`
    case 'through':
      return `t|${e.v}|${e.link}|${e.from}|${e.to}`
    case 'arrival':
      return `a|${e.v}|${e.node}`
    case 'at-node':
      return `n|${e.v}|${e.node}|${e.via}`
    case 'pass-wait':
      return `w|${e.v}|${e.link}|${e.node}|${e.by}|${e.holder}|${e.zcu}`
    case 'pass-ok':
      return `o|${e.v}|${e.link}|${e.node}|${e.waitMs}`
    case 'pause':
      return `p|${e.v}|${e.phase}|${e.reason}`
    case 'path':
      return `r|${e.v}|${e.nodes.join(',')}`
    default:
      return `${e.k}|${e.v}`
  }
}

/** 같은 차량의 같은 주행 명령(출발 · 도착 노드)이 이 시간 안에 다시 오면 같은 명령의 다른 파일 기록으로 본다. */
export const GO_DUPLICATE_WINDOW_MS = 1000

/**
 * 시각 → 입력 순서로 정렬하고 중복을 뺀다.
 * - 주행 명령: SIDEA(add) · SIDEB(exec) 두 파일 기록을 하나로(먼저 온 것만)
 * - 완전히 같은 이벤트(같은 차량 · 시각 · 내용)는 하나만
 */
export function sortAndDedupe(events: PositionEvent[]): { events: PositionEvent[]; duplicates: number } {
  const sorted = [...events].sort((a, b) => a.t - b.t || a.seq - b.seq)
  const lastGo = new Map<string, number>()
  // 완전히 같은 이벤트는 시각도 같으므로, 같은 시각 안에서만 비교한다(메모리를 시각 하나 분량만 쓴다)
  let seen = new Set<string>()
  let seenAt = Number.NaN
  const out: PositionEvent[] = []
  let duplicates = 0
  for (const e of sorted) {
    if (e.t !== seenAt) {
      seen = new Set()
      seenAt = e.t
    }
    if (e.k === 'go') {
      const key = `${e.v}|${e.from}|${e.to}`
      const prev = lastGo.get(key)
      if (prev !== undefined && e.t - prev <= GO_DUPLICATE_WINDOW_MS) {
        duplicates++
        continue
      }
      lastGo.set(key, e.t)
    } else if (e.k !== 'heard') {
      const key = contentKey(e)
      if (seen.has(key)) {
        duplicates++
        continue
      }
      seen.add(key)
    }
    out.push(e)
  }
  return { events: out, duplicates }
}
