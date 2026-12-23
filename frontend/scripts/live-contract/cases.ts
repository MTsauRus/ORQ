// DSH-514 실시간 위치 공통 검증 케이스(F1) — 서버 · 프론트가 같은 입력으로 맞춰 볼 데이터. 시험 전용, 운영 코드에서 쓰지 않는다.
// 맵: 시험용 고리 맵 ringMap(30)(scripts/live-mock.ts) — 노드 1 ~ 30, 링크 i → i+1 1,000 mm(링크 id = 출발 노드),
//     분기 노드 1 · 11 · 21에서 지름길(1 → 6 = 링크 31, 11 → 16 = 링크 32, 21 → 26 = 링크 33, 각 4,000 mm).
// 값은 모두 지어낸 것이다(실제 로그 줄 없음). 로그 줄의 필드 이름만 실제 시뮬레이터 · Kafka 메시지 구조를 따른다.
//
// 변형의 역할(role)
//  - contract: 계약상 기대(사람이 적음) — 입력 로그 줄 → 서버가 보내야 할 계약 이벤트 · Snapshot 이벤트, 불변조건. 서버 · 프론트 합의 대상.
//              전제는 toWire.ts의 CONVERSION_BASELINE(줄이기 끔 · 받은 순서 seq · D3 걸러내기)이다.
//  - risk: 위험 예시 — 서버가 **만들면 안 되는** 출력과, 그때 프론트가 어떻게 되는지(실측). 계약상 기대가 아니다.
// 프론트 실측(frontendObserved): 지금 수신 모듈 · 계산기가 낸 결과. check()가 핵심 값을 단언하고, 전체는 공통 데이터 파일에 기록한다.
// agreement: 서버 담당자와 협의가 필요한 항목(D1 · D3, 계약 v0.3 검토 초안). 그 기대는 프론트 제안이지 합의된 계약이 아니다.
import assert from 'node:assert/strict'

import type { InputLine, ConvertOptions, GoClearRule } from './toWire.ts'

export const T0 = Date.UTC(2030, 0, 1)
export const VEHICLE = 'OHT-T001'
const SOURCE = { SIDEA: `${VEHICLE}/SideLogger/SIDEA_20300101_00.jsonl`, SIDEB: `${VEHICLE}/SideLogger/SIDEB_20300101_00.jsonl` } as const
let nextOffset = 1000

/** 지어낸 로그 줄 하나(t = T0 기준 ms) */
export function line(t: number, group: string, name: string, data: Record<string, unknown> | null, logType: 'SIDEA' | 'SIDEB' = 'SIDEA'): InputLine {
  nextOffset += 137
  return { device_id: VEHICLE, source: SOURCE[logType], offset: nextOffset, log_type: logType, event_time: new Date(T0 + t).toISOString(), event_group: group, event_name: name, data }
}
export const status = (t: number, cur: number, next: number | null, remain: number | null, vel: number | null) =>
  line(t, 'COM', 'UNIT_REPORT', { at_point: cur, ahead_point: next, gap_mm: remain, vel, goal_point: null })
const go = (t: number, from: number, to: number) => line(t, 'MOT', 'MOVE_ORDER', { src_point: from, dst_point: to, halt_point: null }, 'SIDEB')
const blocked = (t: number, link: number, node: number) => line(t, 'MOT', 'GATE_CHECK', { gate: 'blocked', edge_id: link, node, by: 'zcu', holder: 'OHT-T002', zcu: 'Z1' })
const approved = (t: number, link: number, node: number, waitMs: number) => line(t, 'MOT', 'GATE_CHECK', { gate: 'approved', edge_id: link, node, held_ms: waitMs })
const through = (t: number, link: number, from: number, to: number) => line(t, 'MOT', 'GATE_CHECK', { gate: 'through', edge_id: link, src_point: from, dst_point: to })

/** 계약상 기대 이벤트(사람이 적음). eventId · deviceId · source · eventTime은 입력 줄에서 채운다 */
export type ExpectWire = { line: number; seq: number; kind: string; [field: string]: unknown } | { line: number; dropped: string }
const st = (line: number, seq: number, cur: number, next: number | null, remain: number | null, speed: number | null): ExpectWire =>
  ({ line, seq, kind: 'status', curNode: cur, nextNode: next, remainMm: remain, speedMmS: speed, destNode: null })
const gw = (line: number, seq: number, from: number, to: number): ExpectWire => ({ line, seq, kind: 'go', fromNode: from, toNode: to, stopNode: null })
const pw = (line: number, seq: number): ExpectWire => ({ line, seq, kind: 'pass-wait', linkId: 13, node: 14, by: 'zcu', holder: 'OHT-T002', zcu: 'Z1' })

/** 프론트 계산기 실측 한 점 */
export interface ObservedPosition {
  at: number
  place: { node: number } | { link: number; offset: number }
  kind: string
  state: string
  stopReason: string | null
  extrapolatedMm: number
  predictionLimited: boolean
}
export interface TrackerObserved {
  ingest: string[]
  positions: ObservedPosition[]
}
export interface FeedObserved {
  state: string
  stats: Record<string, unknown>
  vehicleSeq: number | null
  place: unknown
  checkpoints: { label: string; state: string; resyncs: number }[]
}

export type Role = 'contract' | 'risk'

/** 변환 + 계산기 변형: 로그 줄 → (계약 이벤트) → LiveTracker */
export interface TrackerVariant {
  name: string
  role?: Role
  /** risk일 때 무엇이 위험한지 */
  risk?: string
  convert?: ConvertOptions
  lines: InputLine[]
  /** contract: 계약상 기대 / risk: 서버가 이렇게 보내면(위험 출력) — 입력 줄마다 하나씩 */
  expectWire: ExpectWire[]
  /** 위치를 물을 시각(T0 기준 ms) — 마지막 이벤트 시각 이후 */
  at: number[]
  check(o: TrackerObserved): void
  /** F4 참고용 관찰 — 계약을 바꾸지 않는다 */
  note?: string
}
/** Snapshot 변형: 로그 줄 → 계약 이벤트 → Snapshot 차량 events(서버 몫, 규칙 rule) → snapshotVehicleEvents → LiveTracker */
export interface SnapshotVariant {
  name: string
  role?: Role
  risk?: string
  rule: GoClearRule
  lines: InputLine[]
  /** Snapshot events로 남아야 할 이벤트(보낸 seq · 종류) — contract면 계약상 기대, risk면 위험 출력 */
  expectSnapshot: { seq: number; kind: string }[]
  at: number[]
  check(o: TrackerObserved): void
}
/** 수신 모듈 변형: 계약 메시지를 차례로 넣는다 */
export type FeedStep =
  | { op: 'snapshotResponse'; snapshot: unknown }
  | { op: 'start' }
  | { op: 'send'; message: unknown }
  | { op: 'advance'; ms: number }
  | { op: 'flush' }
  | { op: 'checkpoint'; label: string }
export interface FeedVariant {
  name: string
  steps: FeedStep[]
  check(o: FeedObserved): void
}

export interface VectorCase {
  id: string
  title: string
  /** 계약 불변조건(서버 · 프론트 모두) */
  invariants: string[]
  /** 서버 담당자와 협의가 필요한 항목 */
  agreement?: { id: 'D1' | 'D3'; question: string }[]
  refs: string[]
  tracker?: TrackerVariant[]
  snapshot?: SnapshotVariant[]
  feed?: FeedVariant[]
}

// ---------------------------------------------------------------- 단언 도우미
const p = (o: TrackerObserved, i: number) => o.positions[i]
const onLink = (x: ObservedPosition, link: number, offset: number) => assert.deepEqual(x.place, { link, offset })
const atNode = (x: ObservedPosition, node: number) => assert.deepEqual(x.place, { node })

// ---------------------------------------------------------------- 계약 메시지 도우미(수신 모듈 케이스)
const wev = (seq: number, t: number, cur: number, next: number, remain: number, speed: number) => ({
  eventId: `${VEHICLE}|${SOURCE.SIDEA}|${9000 + seq}`, deviceId: VEHICLE, seq, eventTime: T0 + t, source: 'SIDEA',
  kind: 'status', curNode: cur, nextNode: next, remainMm: remain, speedMmS: speed, destNode: null,
})
const delta = (streamId: string, streamSeq: number, events: unknown[]) => ({ type: 'delta', streamId, streamSeq, serverTime: T0 + streamSeq * 200, events })
const snap = (streamId: string, streamSeq: number, vehicleSeq: number, events: ReturnType<typeof wev>[]) => ({
  type: 'snapshot', streamId, streamSeq, serverTime: T0 + streamSeq * 200,
  vehicles: vehicleSeq === 0 ? [] : [{ deviceId: VEHICLE, seq: vehicleSeq, lastEventTime: events.at(-1)?.eventTime ?? T0, events }],
})

// ---------------------------------------------------------------- 케이스
function cases(): VectorCase[] {
  // 5 ~ 7에서 같이 쓰는 대기 장면: 링크 13(13 → 14) 위에서 노드 14 통과 허가를 기다린다
  const waitBase = () => {
    const lines = [status(0, 13, 14, 500, 1000), ...Array.from({ length: 10 }, (_, i) => blocked(200 + i * 100, 13, 14)), status(1000, 13, 14, 200, 0)]
    const wire: ExpectWire[] = [st(0, 1, 13, 14, 500, 1000), ...Array.from({ length: 10 }, (_, i) => pw(i + 1, i + 2)), st(11, 12, 13, 14, 200, 0)]
    return { lines, wire }
  }
  return [
    {
      id: 'C01', title: '정상 직선 이동', refs: ['normalize.ts normalizeRecord COM/UNIT_REPORT', 'live.ts placeOf · compute · advance (maxExtrapolationMs 2,000)'],
      invariants: ['상태 송신(next ≠ cur, 0 ≤ remain ≤ 링크 길이)은 링크 위 자리(offset = 길이 − remain)', '마지막 관측 뒤 최대 2초까지만 예측해 민다(프론트 설정)'],
      tracker: [{
        name: '링크 3 위 1 m/s', lines: [status(0, 3, 4, 600, 1000)], expectWire: [st(0, 1, 3, 4, 600, 1000)], at: [0, 300, 3000],
        check: (o) => { onLink(p(o, 0), 3, 400); assert.equal(p(o, 0).kind, 'observed'); onLink(p(o, 1), 3, 700); assert.equal(p(o, 2).extrapolatedMm, 2000); assert.equal(p(o, 2).predictionLimited, true) },
      }],
    },
    {
      id: 'C02', title: '분기점 통과 — 근거 없음 · 주행 명령 · 경로', refs: ['live.ts nextLinkFrom (명령 → 경로 → 멈춤, commandValidMs 5분)'],
      invariants: ['노드 위 다음 링크는 주행 명령 · 경로로만 고른다(상태 송신의 next가 아님)', '분기에서 근거가 없으면 고르지 않고 노드에서 멈춘다(ambiguous)', '주행 명령 · 경로는 그 분기에 닿기 전에 보낸다(상태 송신보다 늦게 내보내지 않는다)'],
      tracker: [
        { name: '근거 없음', lines: [status(0, 10, 11, 200, 1000)], expectWire: [st(0, 1, 10, 11, 200, 1000)], at: [1000],
          check: (o) => { atNode(p(o, 0), 11); assert.equal(p(o, 0).stopReason, 'ambiguous'); assert.equal(p(o, 0).extrapolatedMm, 200) } },
        { name: '주행 명령 11 → 16', lines: [line(-500, 'MOT', 'MOVE_ORDER', { src_point: 11, dst_point: 16, halt_point: 20 }, 'SIDEB'), status(0, 10, 11, 200, 1000)],
          expectWire: [{ line: 0, seq: 1, kind: 'go', fromNode: 11, toNode: 16, stopNode: 20 }, st(1, 2, 10, 11, 200, 1000)], at: [1000],
          check: (o) => onLink(p(o, 0), 32, 800) },
        { name: '경로만 [10, 11, 16, 17]', lines: [line(-500, 'MOT', 'ROUTE_PLAN', { path: [10, 11, 16, 17] }), status(0, 10, 11, 200, 1000)],
          expectWire: [{ line: 0, seq: 1, kind: 'path', nodes: [10, 11, 16, 17] }, st(1, 2, 10, 11, 200, 1000)], at: [1000],
          check: (o) => onLink(p(o, 0), 32, 800) },
      ],
    },
    {
      id: 'C03', title: '분기 노드 도착 — 도착은 주행 명령을 지우지 않는다', refs: ['live.ts observe (arrival → 정지, passed 없음)', 'live.ts nextLinkFrom'],
      invariants: ['도착은 그 노드에서 정지', '도착으로는 그 노드에서 나가는 주행 명령을 지우지 않는다 — 그 명령으로 다시 출발한다'],
      tracker: [{
        name: '명령 11 → 16 · 노드 11 도착 · 남은 거리 없는 주행 상태 송신', lines: [go(-200, 11, 16), line(0, 'MOT', 'REACHED', { node: 11 }), status(2000, 11, 16, null, 1000)],
        expectWire: [gw(0, 1, 11, 16), { line: 1, seq: 2, kind: 'arrival', node: 11 }, st(2, 3, 11, 16, null, 1000)], at: [2300],
        check: (o) => { onLink(p(o, 0), 32, 300); assert.equal(p(o, 0).state, 'moving') },
      }],
    },
    {
      id: 'C04', title: '분기 노드 출발 · 주행 명령 정리 기준(D1)', refs: ['live.ts observe (passed = 링크 위 자리의 출발 노드 · through.from → 명령 삭제)', 'toWire.ts snapshotEventsOf', 'liveContract.ts snapshotVehicleEvents'],
      invariants: ['출발(남은 거리가 유효한 링크 위 상태 송신, 또는 through)은 그 출발 노드의 주행 명령을 지운다', 'Snapshot으로 다시 세운 차량도 분기 근거를 잃지 않아야 한다'],
      agreement: [{ id: 'D1', question: 'Snapshot용 주행 명령을 지우는 기준을 "through.fromNode = X, 또는 상태 송신이 X에서 나가는 링크 위 자리(next ≠ cur = X, 0 ≤ remain ≤ 링크 길이)일 때만"으로 할 수 있는가 — v0.2의 "curNode = X이고 nextNode ≠ X"는 남은 거리가 없을 때 명령을 너무 일찍 지운다' }],
      tracker: [{
        name: '링크 32로 출발하면 명령이 지워짐 — 3초 뒤 노드 11 위 상태 송신은 분기에서 멈춤', lines: [go(-200, 11, 16), status(0, 11, 16, 3900, 1000), status(3000, 11, 16, null, 1000)],
        expectWire: [gw(0, 1, 11, 16), st(1, 2, 11, 16, 3900, 1000), st(2, 3, 11, 16, null, 1000)], at: [3500],
        // 명령이 남아 있었다면 링크 32로 갔을 것(C03) — 멈춘 것이 출발로 명령이 지워졌다는 근거.
        // 3초 간격은 계산기의 '지나온 자리' 판정 창(staleWindowMs 2초)보다 길어야 한다 — 그 설정이 바뀌면 이 변형도 고친다
        check: (o) => { assert.deepEqual(o.ingest, ['go#1:accepted', 'status#2:accepted', 'status#3:accepted']); atNode(p(o, 0), 11); assert.equal(p(o, 0).stopReason, 'ambiguous') },
      }],
      snapshot: [
        { name: '[계약 · D1 초안] 남은 거리 없는 주행 상태 송신(노드 11, next 16) — 명령을 남긴 Snapshot', rule: 'v0.3-draft',
          lines: [go(-300, 11, 16), status(0, 11, 16, null, 1000)], expectSnapshot: [{ seq: 1, kind: 'go' }, { seq: 2, kind: 'status' }], at: [1000],
          check: (o) => onLink(p(o, 0), 32, 1000) },
        { name: '[위험 · v0.2 규칙] 같은 입력에서 명령을 지운 Snapshot', role: 'risk', rule: 'v0.2', risk: 'Snapshot으로 다시 세운 차량이 분기 노드에서 멈춘다',
          lines: [go(-300, 11, 16), status(0, 11, 16, null, 1000)], expectSnapshot: [{ seq: 2, kind: 'status' }], at: [1000],
          check: (o) => { atNode(p(o, 0), 11); assert.equal(p(o, 0).stopReason, 'ambiguous') } },
      ],
    },
    {
      id: 'C05', title: '대기 시작', refs: ['live.ts apply pass-wait · advance (wait-node) · compute (waiting)'],
      invariants: ['대기 노드를 지나 예측하지 않는다', '대기 노드에서 멈추면 상태는 waiting'],
      tracker: [{
        name: '노드 14 통과 대기', lines: waitBase().lines.slice(0, 2), expectWire: waitBase().wire.slice(0, 2), at: [300, 1500],
        check: (o) => { onLink(p(o, 0), 13, 800); assert.equal(p(o, 0).state, 'moving'); atNode(p(o, 1), 14); assert.equal(p(o, 1).state, 'waiting'); assert.equal(p(o, 1).stopReason, 'wait-node') },
      }],
    },
    {
      id: 'C06', title: '대기 유지(반복 대기 기록)', refs: ['live.ts apply pass-wait (대기 시각 갱신) · observe (reached → 대기 닫음)'],
      invariants: ['허가 전까지 대기는 열려 있다(상태 waiting)', '반복 기록을 줄이지 않은 기준선의 기대다 — 반복 전송 규칙은 v0.2 그대로(D2, F4에서 검증)'],
      tracker: [
        { name: '0.1초마다 10번 + 정지 상태 송신', ...(() => { const b = waitBase(); return { lines: b.lines, expectWire: b.wire } })(), at: [1100, 3000],
          check: (o) => { for (const x of o.positions) { onLink(x, 13, 800); assert.equal(x.state, 'waiting') } } },
        { name: '[F4 참고 · 계약 변경 아님] 첫 대기 한 건만', lines: (() => { const b = waitBase(); return [b.lines[0], b.lines[1], b.lines[11]] })(),
          expectWire: [st(0, 1, 13, 14, 500, 1000), pw(1, 2), st(2, 3, 13, 14, 200, 0)], at: [1100, 3000],
          note: '차량이 대기 노드에 닿지 않은 동안은 반복 없이도 결과가 같다(실제 로그 500대: 허가 전 대기 노드 도달 0건). 반복을 줄일지는 F4에서 정한다',
          check: (o) => { for (const x of o.positions) assert.equal(x.state, 'waiting') } },
      ],
    },
    {
      id: 'C07', title: '대기 종료 · 허가 뒤 대기(D3)', refs: ['live.ts apply pass-ok (대기 시각보다 이른 허가는 late) · pass-wait (닿지 않았으면 다시 엶)', 'toWire.ts toWireEvents (D3 걸러내기)'],
      invariants: [
        '허가로 대기가 닫히고 통과 뒤 정상 진행',
        'D3: 같은 노드 허가 뒤, 그 허가보다 이르거나 같은 시각의 대기(재전송 · 정렬 지연)는 보내지 않는다',
        'D3: 허가보다 늦은 시각의 같은 노드 대기는 새 대기로 보낸다(실제 로그: 허가 뒤 노드 통과 전 다시 대기 460건, 모두 허가보다 늦은 시각)',
        '허가는 이미 보낸 같은 노드 마지막 대기보다 이른 시각이 아니어야 한다(실제 로그 0건 — 원본 순서대로 보내면 지켜짐)',
      ],
      agreement: [{ id: 'D3', question: '같은 노드 허가 뒤 그 허가보다 이르거나 같은 시각의 대기(재전송 · 정렬 지연)를 서버가 걸러 줄 수 있는가. 허가를 마지막 대기보다 이른 시각으로 내보내는 경우(순서 바꿈)가 없도록 할 수 있는가' }],
      tracker: [
        { name: '허가 → 출발 → 통과', ...(() => {
          const b = waitBase()
          return { lines: [...b.lines, approved(1200, 13, 14, 1000), status(1300, 13, 14, 150, 1000), through(1450, 13, 13, 14)],
            expectWire: [...b.wire, { line: 12, seq: 13, kind: 'pass-ok', linkId: 13, node: 14, waitMs: 1000 }, st(13, 14, 13, 14, 150, 1000), { line: 14, seq: 15, kind: 'through', linkId: 13, fromNode: 13, toNode: 14 }] }
        })(), at: [1450, 1600],
          check: (o) => { atNode(p(o, 0), 14); assert.equal(p(o, 0).state, 'moving'); onLink(p(o, 1), 14, 150) } },
        { name: '[계약 · D3 초안] 허가(1,200) 뒤 늦게 도착한 옛 대기(1,150)는 보내지 않음', ...(() => {
          const b = waitBase()
          return { lines: [...b.lines, approved(1200, 13, 14, 1000), blocked(1150, 13, 14), status(1300, 13, 14, 150, 1000)],
            expectWire: [...b.wire, { line: 12, seq: 13, kind: 'pass-ok', linkId: 13, node: 14, waitMs: 1000 }, { line: 13, dropped: 'D3: 허가보다 이르거나 같은 시각의 같은 노드 대기' }, st(14, 14, 13, 14, 150, 1000)] }
        })(), at: [1500],
          check: (o) => { assert.equal(p(o, 0).state, 'moving'); assert.equal(p(o, 0).stopReason, null) } },
        { name: '[위험] 같은 입력을 걸러내지 않고 그대로 보냄 — 옛 대기가 대기를 다시 엶', role: 'risk', convert: { d3: false }, risk: '허가 뒤에도 노드 14 앞에서 멈추고 waiting으로 보인다',
          ...(() => {
            const b = waitBase()
            return { lines: [...b.lines, approved(1200, 13, 14, 1000), blocked(1150, 13, 14), status(1300, 13, 14, 150, 1000)],
              expectWire: [...b.wire, { line: 12, seq: 13, kind: 'pass-ok', linkId: 13, node: 14, waitMs: 1000 }, pw(13, 14), st(14, 15, 13, 14, 150, 1000)] }
          })(), at: [1500],
          check: (o) => { atNode(p(o, 0), 14); assert.equal(p(o, 0).state, 'waiting'); assert.equal(p(o, 0).stopReason, 'wait-node') } },
        { name: '[계약] 허가(1,200) 뒤 더 늦은 대기(1,300) — 새 대기로 보냄', ...(() => {
          const b = waitBase()
          return { lines: [...b.lines, approved(1200, 13, 14, 1000), status(1250, 13, 14, 180, 1000), blocked(1300, 13, 14)],
            expectWire: [...b.wire, { line: 12, seq: 13, kind: 'pass-ok', linkId: 13, node: 14, waitMs: 1000 }, st(13, 14, 13, 14, 180, 1000), pw(14, 15)] }
        })(), at: [1500],
          check: (o) => { atNode(p(o, 0), 14); assert.equal(p(o, 0).state, 'waiting') } },
        { name: '[위험] 허가 시각(1,050)이 이미 보낸 마지막 대기(1,100)보다 이름 — 허가가 무시됨', role: 'risk', risk: '허가가 late로 버려져 waiting이 남는다(실제 로그에서는 이 순서 0건)', ...(() => {
          const b = waitBase()
          return { lines: [...b.lines, approved(1050, 13, 14, 850)], expectWire: [...b.wire, { line: 12, seq: 13, kind: 'pass-ok', linkId: 13, node: 14, waitMs: 850 }] }
        })(), at: [1200],
          check: (o) => { assert.equal(o.ingest.at(-1), 'pass-ok#13:late'); assert.equal(p(o, 0).state, 'waiting') } },
      ],
    },
    {
      id: 'C08', title: '이벤트 중복', refs: ['계약 v0.2 §6-3(identity 중복 제거 뒤 seq)', 'liveFeed.ts applyEvent · applyDelta (중복)', 'live.ts observe (duplicate)'],
      invariants: ['같은 원본 줄(identity = device_id · source · offset)은 한 번만 보낸다', '같은 seq · 같은 streamSeq는 프론트가 버린다'],
      tracker: [
        { name: '같은 원본 줄이 두 번(재전송) → 한 번만', ...(() => { const a = status(0, 3, 4, 600, 1000); return { lines: [a, { ...a }], expectWire: [st(0, 1, 3, 4, 600, 1000), { line: 1, dropped: '중복 원본 줄(identity)' }] } })(), at: [0],
          check: (o) => assert.deepEqual(o.ingest, ['status#1:accepted']) },
        { name: '내용이 같은 다른 원본 줄 두 개 → 둘 다 보냄, 계산기가 중복으로 거름', lines: [status(0, 3, 4, 600, 1000), status(0, 3, 4, 600, 1000)],
          expectWire: [st(0, 1, 3, 4, 600, 1000), st(1, 2, 3, 4, 600, 1000)], at: [0], check: (o) => assert.deepEqual(o.ingest, ['status#1:accepted', 'status#2:duplicate']) },
      ],
      feed: [{
        name: '같은 seq 두 번 · 같은 Delta 두 번', steps: [{ op: 'snapshotResponse', snapshot: snap('s1', 0, 0, []) }, { op: 'start' }, { op: 'flush' },
          { op: 'send', message: delta('s1', 1, [wev(1, 0, 3, 4, 600, 1000), wev(1, 0, 3, 4, 600, 1000)]) }, { op: 'send', message: delta('s1', 1, [wev(1, 0, 3, 4, 600, 1000)]) }],
        check: (o) => { assert.equal(o.stats.duplicateEvents, 1); assert.equal(o.stats.duplicateDeltas, 1); assert.equal(o.stats.resyncs, 0) },
      }],
    },
    {
      id: 'C09', title: '이벤트 누락', refs: ['liveFeed.ts applyEvent · armGapCheck (reorderWindowMs) · applyDelta (delta-gap)'],
      invariants: ['차량 seq 빈틈은 기다렸다(기본 2초, 이 케이스 1초) 채워지지 않으면 Snapshot부터', 'streamSeq 빈틈은 바로 Snapshot부터'],
      feed: [
        { name: '차량 seq 2 누락 — 0.999초엔 아직 기다림, 1초에 다시 맞춤', steps: [{ op: 'snapshotResponse', snapshot: snap('s1', 0, 0, []) }, { op: 'start' }, { op: 'flush' },
          { op: 'send', message: delta('s1', 1, [wev(1, 0, 3, 4, 600, 1000)]) }, { op: 'send', message: delta('s1', 2, [wev(3, 400, 3, 4, 200, 1000)]) },
          { op: 'snapshotResponse', snapshot: snap('s1', 2, 3, [wev(3, 400, 3, 4, 200, 1000)]) }, { op: 'advance', ms: 999 }, { op: 'flush' }, { op: 'checkpoint', label: '0.999초' },
          { op: 'advance', ms: 1 }, { op: 'flush' }],
          check: (o) => { assert.deepEqual(o.checkpoints[0], { label: '0.999초', state: 'live', resyncs: 0 }); assert.deepEqual(o.stats.resyncReasons, { 'event-gap': 1 }); assert.equal(o.state, 'live'); assert.equal(o.vehicleSeq, 3) } },
        { name: 'Delta 2 누락 — 바로 다시 맞춤', steps: [{ op: 'snapshotResponse', snapshot: snap('s1', 0, 0, []) }, { op: 'start' }, { op: 'flush' },
          { op: 'send', message: delta('s1', 1, [wev(1, 0, 3, 4, 600, 1000)]) }, { op: 'snapshotResponse', snapshot: snap('s1', 3, 3, [wev(3, 400, 3, 4, 200, 1000)]) },
          { op: 'send', message: delta('s1', 3, [wev(3, 400, 3, 4, 200, 1000)]) }, { op: 'checkpoint', label: '빈틈 직후' }, { op: 'flush' }],
          check: (o) => { assert.deepEqual(o.checkpoints[0], { label: '빈틈 직후', state: 'resyncing', resyncs: 1 }); assert.deepEqual(o.stats.resyncReasons, { 'delta-gap': 1 }); assert.equal(o.state, 'live') } },
      ],
    },
    {
      id: 'C10', title: '순서 역전', refs: ['liveFeed.ts applyEvent (seq 대기 · 이어 넣기)', 'live.ts observe (late)'],
      invariants: ['seq가 뒤바뀌어 와도 순번대로 다시 넣는다(재동기화 없음)', '받은 순서 seq 기준선 — 발생 시각이 이른 위치 관측은 계산기가 late로 버린다'],
      tracker: [{ name: '새 관측(1,000) 뒤 옛 관측(500)', lines: [status(1000, 3, 4, 300, 1000), status(500, 3, 4, 800, 1000)],
        expectWire: [st(0, 1, 3, 4, 300, 1000), st(1, 2, 3, 4, 800, 1000)], at: [1000],
        check: (o) => { assert.deepEqual(o.ingest, ['status#1:accepted', 'status#2:late']); onLink(p(o, 0), 3, 700) } }],
      feed: [{ name: '한 Delta 안 seq 1, 3, 2', steps: [{ op: 'snapshotResponse', snapshot: snap('s1', 0, 0, []) }, { op: 'start' }, { op: 'flush' },
        { op: 'send', message: delta('s1', 1, [wev(1, 0, 3, 4, 600, 1000), wev(3, 400, 3, 4, 200, 1000), wev(2, 200, 3, 4, 400, 1000)]) }],
        check: (o) => { assert.equal(o.stats.reorderedEvents, 1); assert.equal(o.stats.resyncs, 0); assert.equal(o.vehicleSeq, 3) } }],
    },
    {
      id: 'C11', title: 'Snapshot 이후 Delta 적용', refs: ['liveFeed.ts applySnapshot (streamSeq 다음부터 이어 붙임)'],
      invariants: ['Snapshot의 streamSeq = 반영한 마지막 Delta', '그 이하 Delta는 이어 붙이지 않는다'],
      feed: [{ name: 'Snapshot(streamSeq 5) + Delta 5 · 6 · 7', steps: [{ op: 'snapshotResponse', snapshot: snap('s1', 5, 3, [wev(3, 0, 3, 4, 600, 1000)]) }, { op: 'start' },
        { op: 'send', message: delta('s1', 5, [wev(3, 0, 3, 4, 600, 1000)]) }, { op: 'send', message: delta('s1', 6, [wev(4, 200, 3, 4, 400, 1000)]) }, { op: 'flush' },
        { op: 'send', message: delta('s1', 7, [wev(5, 400, 3, 4, 200, 1000)]) }, { op: 'advance', ms: 400 }],
        check: (o) => { assert.equal(o.stats.deltas, 2); assert.equal(o.stats.resyncs, 0); assert.equal(o.vehicleSeq, 5); assert.deepEqual(o.place, { link: 3, offset: 800 }) } }],
    },
    {
      id: 'C12', title: '서버 재시작 · streamId 변경', refs: ['liveFeed.ts onMessage (stream-changed)', '계약 v0.2 §4-7'],
      invariants: ['재시작 = 새 streamId, 차량 seq는 새로 1부터', '다른 streamId 메시지를 받으면 Snapshot부터'],
      feed: [{ name: 's1 진행 중 s2 Delta 도착', steps: [{ op: 'snapshotResponse', snapshot: snap('s1', 0, 0, []) }, { op: 'start' }, { op: 'flush' },
        { op: 'send', message: delta('s1', 1, [wev(1, 0, 3, 4, 600, 1000)]) }, { op: 'snapshotResponse', snapshot: snap('s2', 1, 1, [wev(1, 900, 20, 21, 500, 1000)]) },
        { op: 'send', message: delta('s2', 1, [wev(1, 900, 20, 21, 500, 1000)]) }, { op: 'flush' }, { op: 'flush' }, { op: 'advance', ms: 1000 }],
        check: (o) => { assert.deepEqual(o.stats.resyncReasons, { 'stream-changed': 1 }); assert.equal(o.state, 'live'); assert.deepEqual(o.place, { link: 20, offset: 600 }) } }],
    },
    {
      id: 'C13', title: '위치와 무관한 줄 · 필드 오류 · 계약에 없는 종류', refs: ['normalize.ts normalizeRecord (null · ok:false)', 'live.ts apply heard · compute (offlineMs)'],
      invariants: ['위치와 무관한 줄 · 현재 노드가 없는 상태 송신은 heard(무수신 판단용, D4)', '필수 필드 오류 줄은 보내지 않는다', 'MOT/HALT는 계약에 없다(계산기가 쓰지 않음)', 'heard 합치기(v0.2 §6-5, 2초에 최대 1건)를 끈 기준선의 기대다 — 합치면 heard 수와 seq가 달라진다'],
      tracker: [{ name: '무관 · 오류 · 일시정지 · cur 없음',
        lines: [line(0, 'IO', 'SENSOR_X', { x: 1 }), line(10, 'MOT', 'REACHED', {}), line(20, 'MOT', 'HALT', { phase: 'start', reason: 'lidar' }), status(30, 0, null, null, null)],
        expectWire: [{ line: 0, seq: 1, kind: 'heard' }, { line: 1, dropped: '필수 필드 오류(node)' }, { line: 2, dropped: '계약에 없는 종류(pause)' }, { line: 3, seq: 2, kind: 'heard' }], at: [30],
        check: (o) => { assert.deepEqual(o.ingest, ['heard#1:accepted', 'heard#2:accepted']); assert.deepEqual(o.positions, []) } }],
    },
  ]
}

export const VECTOR_CASES: VectorCase[] = cases()
