// 차량 상태 · 위치 등급 표시 규칙(DSH-514). 색과 이름을 한곳에 둬 DSH-505 장비 상태 화면과 맞출 때 여기만 바꾼다.
// 런타임 import 없음.
import type { MotionState, PositionKind } from './model.ts'
import { CONTROL_STYLE, type ControlState } from '../../devices/controlState.ts'

export interface StateStyle {
  color: string
  label: string
  /** 지도에서 속을 비워(테두리만) 그린다 — 지금 위치를 모르는 상태라 칠한 차량과 구분 */
  hollow?: boolean
  /** DSH-505 상태(운행 · 대기 · 경고 · 오류 · 무수신)와 맞출 때의 대응 후보 — 아직 합의 전 */
  dsh505?: string
}

// DSH-524: 주행 초록 · 정지 회색 · 구간 대기 노랑. 표 · 상세 · 2D · 3D 가 이 색을 같이 쓴다.
// 정지가 회색이 되어 무수신 · 근거 없음은 더 옅은 회색에 속을 비워(지도) 정지와 구분한다.
export const VEHICLE_STATE_STYLE: Record<MotionState, StateStyle> = {
  moving: { color: '#3a9b67', label: '주행', dsh505: '운행' },
  stopped: { color: '#7c8594', label: '정지', dsh505: '대기' },
  waiting: { color: '#dba043', label: '구간 대기', dsh505: '대기' },
  offline: { color: '#b4bcc8', label: '무수신', hollow: true, dsh505: '무수신' },
  // 근거가 없는 상태를 정상으로 칠하지 않는다
  unknown: { color: '#c8ced8', label: '상태 근거 없음', hollow: true },
}

export const vehicleStateStyle = (s: MotionState): StateStyle => VEHICLE_STATE_STYLE[s]

/** 지도에 칠할 차량 색(DSH-524): 관제 상태가 있으면 상단 바와 같은 색(이상 빨강 · 정상 초록 · 구간 대기 노랑 · 무수신 보라 · 모름 회색), 없으면 운행 상태 색 */
export const vehicleColor = (p: { state: MotionState; control?: ControlState | 'unknown' }): string =>
  p.control ? CONTROL_STYLE[liveControl(p.control, p.state)].color : VEHICLE_STATE_STYLE[p.state].color

/**
 * 주행 · 구간 대기는 실시간 위치로 바로 바꾼다: 서버 관제 상태(장비 상태 API, 5초 주기 + 2초 캐시)를 기다리면 구간 대기를 마치고 출발한 차량이
 * 몇 초 동안 노랗게 남는다. 같은 근거(열린 통과 대기)를 위치 계산기가 먼저 알므로 — 대기 중이면 구간 대기, 움직이면 주행.
 * 이상 · 무수신 · 모름은 서버 판정 그대로
 */
export function liveControl(control: ControlState | 'unknown', state: MotionState): ControlState | 'unknown' {
  if (control !== 'normal' && control !== 'waiting') return control
  if (state === 'waiting') return 'waiting'
  if (state === 'moving') return 'normal'
  return control
}

export const POSITION_KIND_LABEL: Record<PositionKind, string> = {
  observed: '관측',
  estimated: '추정(보간)',
  commanded: '명령',
}

export const ROUTE_SOURCE_LABEL: Record<string, string> = {
  same: '같은 링크 안',
  'direct-link': '두 노드를 잇는 링크',
  'log-path': '로그 경로(MOT/ROUTE_PLAN)',
  'graph-shortest': '방향 그래프 최단 경로(추정)',
}

export const ROUTE_ISSUE_LABEL: Record<string, string> = {
  ambiguous: '같은 길이의 경로가 여럿 — 경로를 정하지 않음',
  unreachable: '레일 방향으로 갈 수 없음',
  'too-far': '시간 안에 갈 수 없는 거리',
  gap: '관측 간격이 길어 보간하지 않음',
}

/**
 * 속을 비워(테두리만) 그릴지: 운행 상태가 무수신 · 근거 없음이고, 관제 상태(상단 바 색)를 모를 때만.
 * 전체 관제는 관제 상태가 있으면 무수신도 다른 차량과 같은 모양을 그 색(무수신 보라)으로 채운다
 */
export function vehicleHollow(p: { state: MotionState; control?: ControlState | 'unknown' }): boolean {
  return !!VEHICLE_STATE_STYLE[p.state].hollow && (!p.control || p.control === 'unknown')
}
