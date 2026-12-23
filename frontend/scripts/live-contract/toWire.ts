// DSH-514 실시간 위치 — 서버 변환 참고 구현(시험 전용 · 운영 코드에서 쓰지 않음, 서버 API 없음).
// 로그 한 줄(Kafka oht.logs.v1 메시지와 같은 필드 이름) → 계약 이벤트(liveContract.ts의 LiveWireEvent).
// 변환 규칙은 프론트 원본(position/normalize.ts의 normalizeRecord)을 그대로 쓰고, 그 결과를 계약 모양으로 바꾸는 부분만 여기 있다.
// 서버가 같은 규칙을 Java로 옮길 때 scripts/fixtures/live-contract-vectors.json의 입력 → 기대 계약 이벤트로 맞춰 본다.
import type { LiveWireEvent } from '../../src/map/position/liveContract.ts'
import { normalizeRecord, type PositionEventBody, type RawRecord } from '../../src/map/position/normalize.ts'

/** 입력 로그 한 줄 — Kafka 메시지(LogEvent)와 같은 이름. data는 data_json을 해석한 객체 */
export interface InputLine {
  device_id: string
  source: string
  offset: number
  log_type: string
  /** UTC ISO 8601(ms) */
  event_time: string
  event_group: string
  event_name: string
  data: Record<string, unknown> | null
}

/** 한 줄의 처리 결과: 계약 이벤트로 보냄 / 보내지 않음(이유) */
export type LineResult = { sent: LiveWireEvent } | { dropped: string }

/** 원본 identity(device_id · source · offset)를 이은 진단용 식별자 — 형식은 서버와 협의 전(계약 v0.2 Q8) */
export const eventIdOf = (l: InputLine) => `${l.device_id}|${l.source}|${l.offset}`

function body(b: PositionEventBody): Record<string, unknown> | null {
  switch (b.k) {
    case 'status':
      return { kind: 'status', curNode: b.cur, nextNode: b.next, remainMm: b.remain, speedMmS: b.vel, destNode: b.dest }
    case 'through':
      return { kind: 'through', linkId: b.link, fromNode: b.from, toNode: b.to }
    case 'arrival':
      return { kind: 'arrival', node: b.node }
    case 'at-node':
      return { kind: 'at-node', node: b.node }
    case 'go':
      return { kind: 'go', fromNode: b.from, toNode: b.to, stopNode: b.stop }
    case 'path':
      return { kind: 'path', nodes: b.nodes }
    case 'pass-wait':
      return { kind: 'pass-wait', linkId: b.link, node: b.node, by: b.by, holder: b.holder, zcu: b.zcu }
    case 'pass-ok':
      return { kind: 'pass-ok', linkId: b.link, node: b.node, waitMs: b.waitMs }
    case 'pause':
      return null // 계약에 없다 — 프론트 계산기가 쓰지 않음(live.ts apply 'pause')
    default:
      return { kind: 'heard' }
  }
}

/**
 * 변환 기준선(이 공통 데이터의 계약상 기대가 전제하는 서버 선택). 계약 v0.2가 열어 둔 선택지 중 아래로 고정했다 —
 * 서버가 줄이기 · 정렬 대기를 켜면 보내는 이벤트 수와 seq가 달라진다(그 경우의 기대는 F4 · 서버 합의 뒤 따로 만든다).
 */
export const CONVERSION_BASELINE = {
  reduction: '끔 — v0.2 §6-5의 줄이기(반복 대기 줄이기 · heard 합치기 · 상태 송신 변경 시에만)를 적용하지 않는다',
  ordering: 'v0.2 §6-4 (a) — 받은 순서대로 seq를 매긴다(정렬 대기 없음)',
  d3: 'v0.3 초안 D3(🔶 합의 전) — 같은 노드 허가 뒤, 그 허가보다 이르거나 같은 시각의 대기(재전송 · 정렬 지연)는 보내지 않는다',
} as const

export interface ConvertOptions {
  firstSeq?: number
  /** D3 걸러내기(기본 켬). 끄면 '서버가 걸러내지 않았을 때' 위험 예시를 만든다 */
  d3?: boolean
}

/**
 * 한 차량의 로그 줄들 → 계약 이벤트. 차량별 seq는 **보낸 이벤트 기준** 1부터(버린 줄은 번호를 쓰지 않는다 — 계약 v0.2 §4-3).
 * 위치와 무관한 줄 · 현재 노드가 없는 상태 송신은 heard로 보낸다(무수신 판단, 계약 v0.3 초안 D4). 줄이기는 하지 않는다(CONVERSION_BASELINE).
 * 같은 원본 줄(identity)이 다시 오면 보내지 않는다.
 */
export function toWireEvents(lines: InputLine[], options: ConvertOptions = {}): LineResult[] {
  let seq = options.firstSeq ?? 1
  const d3 = options.d3 ?? true
  // 같은 원본 줄(재전송 · 프로듀서 재시도)은 한 번만 — 계약 v0.2 §6-3. 실제 서버는 시간 · 개수 창으로 기억한다
  const seen = new Set<string>()
  // D3: 노드별 마지막 허가 시각 — 차량이 그 노드에 닿거나 지나면 지운다(통과 · 도착 · 그 노드의 상태 송신 = 계산기의 reached)
  const okAt = new Map<number, number>()
  return lines.map((l): LineResult => {
    const id = eventIdOf(l)
    if (seen.has(id)) return { dropped: '중복 원본 줄(identity)' }
    seen.add(id)
    const rec: RawRecord = { vehicleId: l.device_id, logType: l.log_type, time: l.event_time, grp: l.event_group, ev: l.event_name, data: l.data }
    const n = normalizeRecord(rec)
    if (!n.ok) return { dropped: `필수 필드 오류(${n.reason})` }
    const t = Date.parse(l.event_time)
    if (!Number.isFinite(t)) return { dropped: '시각 형식 오류' }
    const nb = n.body ?? { k: 'heard' }
    if (d3 && nb.k === 'pass-wait') {
      const ok = okAt.get(nb.node)
      if (ok !== undefined && t <= ok) return { dropped: 'D3: 허가보다 이르거나 같은 시각의 같은 노드 대기' }
    }
    if (nb.k === 'pass-ok') okAt.set(nb.node, t)
    else if (nb.k === 'through') okAt.delete(nb.to)
    else if (nb.k === 'arrival' || nb.k === 'at-node') okAt.delete(nb.node)
    else if (nb.k === 'status') okAt.delete(nb.cur)
    const b = body(nb)
    if (!b) return { dropped: '계약에 없는 종류(pause)' }
    return { sent: { eventId: id, deviceId: l.device_id, seq: seq++, eventTime: t, source: l.log_type, ...b } as LiveWireEvent }
  })
}

/** Snapshot 차량 이벤트 구성 규칙(계약 v0.2 §3-4) — 주행 명령 정리 기준만 D1에 따라 둘 */
export type GoClearRule = 'v0.3-draft' | 'v0.2'

/**
 * 보낸 계약 이벤트들 → Snapshot의 차량 events(계약 v0.2 §3-4 참고 구현, 시험 전용).
 * ① 마지막 status ② 그 뒤 마지막 위치 관측(through · arrival · at-node) ③ 열린 대기 ④ 아직 쓰지 않은 분기 주행 명령(최근 8개) ⑤ 마지막 path.
 * ④ 정리 기준: 'v0.3-draft'(D1 🔶) = through.fromNode = X, 또는 status가 X에서 나가는 링크 위(next ≠ cur = X, 0 ≤ remain ≤ 링크 길이)일 때만.
 *              'v0.2' = through.fromNode = X, 또는 status의 curNode = X이고 nextNode ≠ X일 때(남은 거리와 무관).
 * 계산기의 late · stale 판정(시각이 뒤섞인 관측)은 흉내 내지 않는다 — 이 데이터의 입력은 시각순이다.
 */
export function snapshotEventsOf(sent: LiveWireEvent[], linkLength: (from: number, to: number) => number | null, rule: GoClearRule = 'v0.3-draft'): LiveWireEvent[] {
  let status: LiveWireEvent | null = null
  let pos: LiveWireEvent | null = null
  let wait: (LiveWireEvent & { kind: 'pass-wait' }) | null = null
  let path: LiveWireEvent | null = null
  const go = new Map<number, LiveWireEvent>()
  const closesWait = (node: number) => {
    if (wait && wait.node === node) wait = null
  }
  for (const e of sent) {
    switch (e.kind) {
      case 'status': {
        status = e
        pos = null
        const len = e.nextNode !== null && e.nextNode !== e.curNode ? linkLength(e.curNode, e.nextNode) : null
        const onLinkFromCur = len !== null && e.remainMm !== null && e.remainMm >= 0 && e.remainMm <= len
        if (rule === 'v0.2' ? e.nextNode !== null && e.nextNode !== e.curNode : onLinkFromCur) go.delete(e.curNode)
        // 계산기 reached: 노드 위 자리이거나 그 노드에서 나가는 링크 위
        if (wait && wait.node === e.curNode) closesWait(e.curNode)
        break
      }
      case 'through':
        pos = e
        go.delete(e.fromNode)
        closesWait(e.toNode)
        break
      case 'arrival':
      case 'at-node':
        pos = e
        closesWait(e.node)
        break
      case 'go':
        go.delete(e.fromNode)
        go.set(e.fromNode, e)
        if (go.size > 8) go.delete(go.keys().next().value as number)
        break
      case 'path':
        path = e
        break
      case 'pass-wait':
        wait = e
        break
      case 'pass-ok':
        // 계산기는 대기보다 이른 허가를 late로 버리지만, 여기서는 D3(허가를 마지막 대기보다 이른 시각으로 보내지 않음)를 전제로 그대로 닫는다
        closesWait(e.node)
        break
    }
  }
  const out = [...go.values(), ...(path ? [path] : []), ...(status ? [status] : []), ...(pos ? [pos] : []), ...(wait ? [wait] : [])]
  return out.sort((a, b) => a.eventTime - b.eventTime || a.seq - b.seq)
}
