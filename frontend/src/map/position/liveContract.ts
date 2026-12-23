// 실시간 위치 스트림 메시지 — 임시 계약 초안(DSH-514). 서버 API가 아직 정해지지 않아 프론트 쪽 가정을 타입으로 적어 둔다.
// 서버 메시지(LiveWire*)와 계산기 입력(PositionEvent)을 나누고, 둘을 잇는 변환(wireEventToPosition · snapshotVehicleEvents)만
// 실제 계약에 맞춰 고치면 수신 모듈(liveFeed.ts) · 계산기(live.ts)는 그대로 쓰도록 한다. 런타임 import 없음.
import type { PositionEvent, PositionEventBody } from './normalize.ts'

/**
 * 이벤트 한 건(서버 → 화면). 시각은 로그 발생 시각(UTC ms) — 수집 · 저장 시각이 아니다.
 * - eventId: 원본 식별자(예: 장비 · 로그 파일 · 바이트 위치를 이은 문자열). 같은 원본 줄이면 항상 같은 값
 * - seq: 차량별 이벤트 순번(1부터, 빈틈 없이 1씩). 서버가 차량별로 붙인다 — 누락 · 중복 · 순서 판단의 기준
 */
export type LiveWireEvent = {
  eventId: string
  deviceId: string
  seq: number
  eventTime: number
  /** 원본 로그 종류(SIDEA · SIDEB …). 같은 시각 정렬 · 진단용 */
  source: string
} & LiveWireBody

/** 위치 관련 사건만(그 밖의 로그는 서버가 'heard'로 줄여 보낸다) */
export type LiveWireBody =
  | { kind: 'status'; curNode: number; nextNode: number | null; remainMm: number | null; speedMmS: number | null; destNode: number | null }
  | { kind: 'through'; linkId: number; fromNode: number; toNode: number }
  | { kind: 'arrival'; node: number }
  | { kind: 'at-node'; node: number }
  | { kind: 'go'; fromNode: number; toNode: number; stopNode: number | null }
  | { kind: 'path'; nodes: number[] }
  | { kind: 'pass-wait'; linkId: number; node: number; by: string; holder: string | null; zcu: string | null }
  | { kind: 'pass-ok'; linkId: number; node: number; waitMs: number | null }
  /** DSH-531 이재 호이스트(TRF/LIFT_ORDER → 목표, TRF/LIFT_SAMPLE → 실제 위치, mm). 위치 계산에는 안 쓰고(수신으로만) 3D 견학이 그린다 */
  | { kind: 'hoist'; hoistMm: number | null; slideMm: number | null; hoistTargetMm: number | null; slideTargetMm: number | null }
  | { kind: 'heard' }

/** 처음 상태(차량 하나). seq까지의 이벤트를 반영한 결과다 */
export interface LiveWireVehicle {
  deviceId: string
  /** 이 상태에 반영된 마지막 차량별 순번 */
  seq: number
  /** 이 차량의 마지막 이벤트 시각(무수신 판단) */
  lastEventTime: number
  /**
   * 상태를 다시 세우는 데 필요한 최근 이벤트(마지막 상태 송신 · 그 뒤 위치 관측 · 열린 대기 · 아직 지나지 않은 분기의 주행 명령 · 경로).
   * '열린 대기'는 허가가 없고 그 노드를 아직 지나지 않은 것만 — 중간 이벤트 없이 다시 세우므로 이미 지난 대기를 넣으면 닫을 근거가 없다
   */
  events: LiveWireEvent[]
}

/**
 * 처음 상태 묶음. streamSeq = 이 묶음에 반영된 마지막 스트림 순번.
 * 화면은 스트림을 먼저 연결해 Delta를 쌓아 두고 Snapshot을 받은 뒤, streamSeq 다음 Delta부터 이어 붙인다(그 사이 누락 없음).
 */
export interface LiveSnapshot {
  type: 'snapshot'
  streamId: string
  streamSeq: number
  serverTime: number
  vehicles: LiveWireVehicle[]
}

/** 변경 묶음. streamSeq는 연결(streamId)마다 1씩 빈틈 없이 는다 */
export interface LiveDelta {
  type: 'delta'
  streamId: string
  streamSeq: number
  serverTime: number
  events: LiveWireEvent[]
}

/** 데이터가 없어도 주기적으로 — 연결 살아 있음 확인 */
export interface LiveHeartbeat {
  type: 'heartbeat'
  streamId: string
  /** 지금까지 보낸 마지막 Delta 순번(빈 시간에도 누락 확인) */
  streamSeq: number
  serverTime: number
}

/** 서버가 이어 보낼 수 없음(버퍼 넘침 등) — 화면은 Snapshot부터 다시 */
export interface LiveResyncRequired {
  type: 'resync-required'
  streamId: string
  reason: string
}

export type LiveStreamMessage = LiveDelta | LiveHeartbeat | LiveResyncRequired

/** 서버 이벤트 → 계산기 입력. 실제 계약이 정해지면 이 함수만 고친다 */
export function wireEventToPosition(e: LiveWireEvent): PositionEvent {
  let body: PositionEventBody
  switch (e.kind) {
    case 'status':
      body = { k: 'status', cur: e.curNode, next: e.nextNode, dest: e.destNode, vel: e.speedMmS, remain: e.remainMm }
      break
    case 'through':
      body = { k: 'through', link: e.linkId, from: e.fromNode, to: e.toNode }
      break
    case 'arrival':
      body = { k: 'arrival', node: e.node }
      break
    case 'at-node':
      body = { k: 'at-node', node: e.node, via: 'find-node' }
      break
    case 'go':
      body = { k: 'go', from: e.fromNode, to: e.toNode, stop: e.stopNode }
      break
    case 'path':
      body = { k: 'path', nodes: e.nodes }
      break
    case 'pass-wait':
      body = { k: 'pass-wait', link: e.linkId, node: e.node, by: e.by, holder: e.holder, zcu: e.zcu }
      break
    case 'pass-ok':
      body = { k: 'pass-ok', link: e.linkId, node: e.node, waitMs: e.waitMs }
      break
    default:
      body = { k: 'heard' }
  }
  return { ...body, v: e.deviceId, t: e.eventTime, src: e.source, seq: e.seq } as PositionEvent
}

/** Snapshot 차량 → 계산기에 넣을 이벤트(시각 · 순번 순). 마지막 이벤트 시각은 수신 기록으로 더한다 */
export function snapshotVehicleEvents(v: LiveWireVehicle): PositionEvent[] {
  const out = [...v.events].sort((a, b) => a.eventTime - b.eventTime || a.seq - b.seq).map(wireEventToPosition)
  out.push({ k: 'heard', v: v.deviceId, t: v.lastEventTime, src: 'snapshot', seq: v.seq })
  return out
}
