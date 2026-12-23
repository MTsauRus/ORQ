// 기기 상세 순환 보기: 고른 관제 상태(상태 필터)의 기기, 또는 전체 기기의 기기 상세를 차례로 돌려 보인다.
// 전체 관제 첫 화면은 전체 지도다(FIX-1112 — 전에는 이상 기기 순환이 첫 화면이었다). 순환은 지도의 '순환 보기'로만 켠다.
// 상태만 갖는 작은 저장소(화면과 분리 — Node 시험 scripts/check-rotation.ts). 실제 넘기기 · 타이머는 전체 관제 화면(useAbnormalRotation)이 한다.
//
// - 켜짐: 지도의 '순환 보기'(상태 필터의 기기 · 없으면 전체).
// - 꺼짐: 사용자가 직접 기기를 고르거나 '전체 맵으로 돌아가기' · 메뉴의 전체 관제로 지도를 열 때(순환이 바꾼 선택이 아니면 끈다).
// - 순환이 바꾼 기기 상세는 주소 기록을 쌓지 않고 바꿔 적는다(뒤로가기 한 번에 전체 관제를 나가게).

/** 한 기기를 보여 주는 시간 */
export const ROTATE_MS = 15_000

import { CONTROL_STYLE, type ControlState } from './controlState.ts'

/** 돌릴 기기: 관제 상태 하나 또는 전체 */
export type RotationTarget = ControlState | 'all'

/** 순환 줄 · 안내에 쓰는 이름 */
export function rotationLabel(target: RotationTarget): string {
  return target === 'all' ? '전체 기기' : `${CONTROL_STYLE[target].label} 기기`
}

export interface RotationState {
  /** 순환 중(꺼지면 사용자가 고른 화면 그대로) */
  active: boolean
  /** 돌릴 기기 */
  target: RotationTarget
  /** 일시 정지(지금 기기에 머묾) */
  paused: boolean
  /** 돌리는 기기(번호 순) */
  ids: readonly string[]
  /** 지금 보여 주는 기기(돌릴 기기가 없으면 null — 전체 지도) */
  current: string | null
  /** 지금 기기로 넘어온 시각(ms) — 남은 시간 표시 */
  since: number
}

let state: RotationState = { active: false, target: 'abnormal', paused: false, ids: [], current: null, since: 0 }
const listeners = new Set<() => void>()
/** 순환이 바꾼 선택(주소 바꿔 적기 · 사용자 선택과 구분) */
let driven: string | null | undefined

function set(next: Partial<RotationState>) {
  state = { ...state, ...next }
  for (const fn of listeners) fn()
}

export const getRotation = (): RotationState => state
export function subscribeRotation(fn: () => void): () => void {
  listeners.add(fn)
  return () => {
    listeners.delete(fn)
  }
}

export function startRotation(target: RotationTarget = 'abnormal', now = Date.now()) {
  // 켜면서 상세를 닫는 선택 변경(null)은 순환이 한 것으로 본다
  driven = null
  set({ active: true, target, paused: false, ids: [], current: null, since: now })
}

export function stopRotation() {
  if (state.active) set({ active: false, paused: false })
}

export function setRotationPaused(paused: boolean, now = Date.now()) {
  if (state.active && state.paused !== paused) set({ paused, since: paused ? state.since : now })
}

/** 순환이 이 기기로 넘김(null = 돌릴 기기가 없어 전체 지도). 선택을 바꾸기 직전에 부른다 */
export function rotationShows(id: string | null, ids: readonly string[], now = Date.now()) {
  driven = id
  set({ current: id, ids, since: now })
}

/** 돌릴 기기 목록만 바뀜(보여 주는 기기 그대로) */
export function rotationIds(ids: readonly string[]) {
  if (ids.length !== state.ids.length || ids.some((id, i) => id !== state.ids[i])) set({ ids })
}

/**
 * 선택이 바뀌었을 때(주소 쓰기 전에 App 이 부른다): 순환이 바꾼 것이면 true(주소 바꿔 적기), 아니면 사용자 선택이라 순환을 끈다.
 */
export function takeRotationChange(selected: string | null): boolean {
  if (driven !== undefined && driven === selected) {
    driven = undefined
    return true
  }
  driven = undefined
  stopRotation()
  return false
}

/** 다음(step 1) · 이전(-1) 기기. 지금 기기가 목록에 없으면(상태가 바뀜) 그 자리 다음 번호부터. 목록이 비면 null */
export function stepRotation(ids: readonly string[], current: string | null, step: 1 | -1): string | null {
  if (!ids.length) return null
  if (current === null) return ids[0]
  const i = ids.indexOf(current)
  if (i >= 0) return ids[(i + step + ids.length) % ids.length]
  // 목록에서 빠진 기기: 번호 순 다음 자리
  const after = ids.findIndex((id) => id.localeCompare(current, undefined, { numeric: true }) > 0)
  if (step === 1) return after < 0 ? ids[0] : ids[after]
  const before = (after < 0 ? ids.length : after) - 1
  return ids[(before + ids.length) % ids.length]
}
