// DSH-514 실시간 위치 서버 응답 해석(잠정 계약 v0.2 — 서버와 합의 전). 서버 JSON을 liveContract.ts 타입으로 바꾸고 모양을 확인한다.
// 서버 계약이 바뀌면(필드 이름 · SSE 이벤트 이름 · 감싼 모양) 이 파일과 전송 경로 설정만 고치고, 수신 모듈(liveFeed.ts) · 계산기는 그대로 쓴다.
// 화면 · 렌더러와 무관한 순수 모듈. 런타임 import 없음(Node 검사 스크립트).
import type { LiveSnapshot, LiveStreamMessage, LiveWireEvent, LiveWireVehicle } from './liveContract.ts'

/** 서버 응답이 계약과 다름. 전송은 연결을 닫고(수신 모듈이 다시 연결) Snapshot은 실패로 돌려준다 */
export class LiveContractError extends Error {
  constructor(message: string) {
    super(message)
    this.name = 'LiveContractError'
  }
}

/** 서버 JSON ↔ 계약 타입. 계약이 바뀌면 이 모양의 다른 구현을 넘긴다 */
export interface LiveWireCodec {
  /** SSE 이벤트 하나(이름 · data 문자열) → 메시지. 모르는 이벤트 이름이면 null(무시) */
  decodeStream(event: string, data: string): LiveStreamMessage | null
  /** Snapshot 응답 본문(JSON 해석 전 문자열) → Snapshot */
  decodeSnapshot(body: string): LiveSnapshot
}

const isObj = (v: unknown): v is Record<string, unknown> => typeof v === 'object' && v !== null && !Array.isArray(v)
const isNum = (v: unknown): v is number => typeof v === 'number' && Number.isFinite(v)
const isSeq = (v: unknown): v is number => Number.isSafeInteger(v) && (v as number) >= 0
const isNode = (v: unknown) => Number.isSafeInteger(v)
const isNodeOrNull = (v: unknown) => v === null || isNode(v)

function fail(what: string): never {
  throw new LiveContractError(what)
}

function parse(text: string, what: string): unknown {
  try {
    return JSON.parse(text)
  } catch {
    return fail(`${what}: JSON이 아님`)
  }
}

/** 종류별로 계산기가 쓰는 번호 필드만 확인한다(모르는 종류는 계산기가 '수신'으로 받으므로 그대로 둔다) */
function kindFieldsOk(e: Record<string, unknown>): boolean {
  switch (e.kind) {
    case 'status':
      return isNode(e.curNode) && isNodeOrNull(e.nextNode) && isNodeOrNull(e.destNode) && (e.remainMm === null || isNum(e.remainMm)) && (e.speedMmS === null || isNum(e.speedMmS))
    case 'through':
      return isNode(e.linkId) && isNode(e.fromNode) && isNode(e.toNode)
    case 'arrival':
    case 'at-node':
      return isNode(e.node)
    case 'go':
      return isNode(e.fromNode) && isNode(e.toNode) && isNodeOrNull(e.stopNode)
    case 'path':
      return Array.isArray(e.nodes) && e.nodes.every(isNode)
    case 'pass-wait':
    case 'pass-ok':
      return isNode(e.linkId) && isNode(e.node)
    case 'hoist':
      return ['hoistMm', 'slideMm', 'hoistTargetMm', 'slideTargetMm'].every((k) => e[k] === null || isNum(e[k]))
    default:
      return true
  }
}

function event(v: unknown, where: string): LiveWireEvent {
  if (!isObj(v)) fail(`${where}: 이벤트가 객체가 아님`)
  if (typeof v.eventId !== 'string' || typeof v.deviceId !== 'string' || v.deviceId === '' || !isSeq(v.seq) || v.seq < 1 || !isNum(v.eventTime) || typeof v.source !== 'string' || typeof v.kind !== 'string') {
    fail(`${where}: 이벤트 공통 필드(eventId · deviceId · seq ≥ 1 · eventTime · source · kind)가 맞지 않음`)
  }
  if (!kindFieldsOk(v)) fail(`${where}: ${v.kind} 이벤트 필드가 맞지 않음`)
  return v as unknown as LiveWireEvent
}

function header(v: Record<string, unknown>, type: string, where: string) {
  if (v.type !== type || typeof v.streamId !== 'string' || v.streamId === '') fail(`${where}: type · streamId가 맞지 않음`)
}

function vehicle(v: unknown, i: number): LiveWireVehicle {
  const where = `snapshot.vehicles[${i}]`
  if (!isObj(v) || typeof v.deviceId !== 'string' || v.deviceId === '' || !isSeq(v.seq) || !isNum(v.lastEventTime) || !Array.isArray(v.events)) {
    fail(`${where}: deviceId · seq · lastEventTime · events가 맞지 않음`)
  }
  const events = v.events.map((e, j) => event(e, `${where}.events[${j}]`))
  for (const e of events) if (e.deviceId !== v.deviceId || e.seq > (v.seq as number)) fail(`${where}: 다른 차량 이벤트이거나 seq가 차량 seq보다 큼`)
  return { deviceId: v.deviceId, seq: v.seq, lastEventTime: v.lastEventTime, events }
}

/** FIX-1111 폴링 응답(GET /api/v1/live/poll). events는 Delta와 같은 이벤트 모양 — seq는 응답한 api의 차량별 순번이라 전송이 다시 매긴다 */
export interface LivePollResponse {
  streamId: string
  serverTime: number
  /** since가 그 api가 이어 줄 수 있는 범위 밖 — Snapshot부터 다시 */
  reset: boolean
  events: LiveWireEvent[]
}

export function decodePoll(body: string): LivePollResponse {
  const m = parse(body, 'poll')
  if (!isObj(m)) fail('poll: 객체가 아님')
  header(m, 'poll', 'poll')
  if (!isNum(m.serverTime) || typeof m.reset !== 'boolean' || !Array.isArray(m.events)) fail('poll: serverTime · reset · events가 맞지 않음')
  return { streamId: m.streamId as string, serverTime: m.serverTime, reset: m.reset, events: m.events.map((e, i) => event(e, `poll.events[${i}]`)) }
}

/** 잠정 계약 v0.2: SSE 이벤트 이름 = 메시지 type(delta · heartbeat · resync-required), data = 메시지 JSON 한 줄 */
export const v02Codec: LiveWireCodec = {
  decodeStream(name, data) {
    if (name !== 'delta' && name !== 'heartbeat' && name !== 'resync-required') return null
    const m = parse(data, name)
    if (!isObj(m)) fail(`${name}: 객체가 아님`)
    header(m, name, name)
    if (name === 'resync-required') {
      if (typeof m.reason !== 'string') fail('resync-required: reason이 없음')
      return { type: 'resync-required', streamId: m.streamId as string, reason: m.reason }
    }
    if (!isSeq(m.streamSeq) || !isNum(m.serverTime)) fail(`${name}: streamSeq · serverTime이 맞지 않음`)
    if (name === 'heartbeat') return { type: 'heartbeat', streamId: m.streamId as string, streamSeq: m.streamSeq, serverTime: m.serverTime }
    if (!Array.isArray(m.events)) fail('delta: events가 배열이 아님')
    return { type: 'delta', streamId: m.streamId as string, streamSeq: m.streamSeq, serverTime: m.serverTime, events: m.events.map((e, i) => event(e, `delta.events[${i}]`)) }
  },
  decodeSnapshot(body) {
    const s = parse(body, 'snapshot')
    if (!isObj(s)) fail('snapshot: 객체가 아님')
    header(s, 'snapshot', 'snapshot')
    if (!isSeq(s.streamSeq) || !isNum(s.serverTime) || !Array.isArray(s.vehicles)) fail('snapshot: streamSeq · serverTime · vehicles가 맞지 않음')
    const vehicles = s.vehicles.map(vehicle)
    const ids = new Set<string>()
    for (const v of vehicles) {
      if (ids.has(v.deviceId)) fail(`snapshot: 같은 차량이 두 번(${v.deviceId.slice(0, 40)})`)
      ids.add(v.deviceId)
    }
    return { type: 'snapshot', streamId: s.streamId as string, streamSeq: s.streamSeq, serverTime: s.serverTime, vehicles }
  },
}
