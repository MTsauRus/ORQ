// DSH-514 4단계: 차량 위치 이벤트 출처 공통 모양. 개발용 로그 로더(devSource)와 저장된 로그 조회(apiSource)가 같은 모양으로
// 시각순 · 중복 제거된 이벤트 묶음을 넘기고, 받는 쪽(VehiclePlayback)은 출처와 상관없이 같은 타임라인 · 위치 계산 · 재생을 쓴다.
import type { PositionEvent } from './normalize.ts'

/**
 * 불러오기 결과.
 * - complete: 요청 범위를 끝까지 받음(재생 가능)
 * - empty: 끝까지 받았지만 위치 이벤트가 없음
 * - partial: 상한에 걸려 일부만 받음 — 완전한 이력이 아니므로 묶음을 넘기지 않는다
 * - cancelled: 사용자가 취소
 * - failed: 요청 · 응답 오류
 */
export type LoadOutcome = 'complete' | 'empty' | 'partial' | 'cancelled' | 'failed'

export interface SourceStats {
  /** 받은 로그 줄(조회 API 행 · 개발 로더 파일 줄) */
  rows: number
  /** 정렬 · 중복 제거 뒤 위치 이벤트 */
  positionEvents: number
  /** 위치 이벤트인데 필요한 필드가 없거나 형식이 틀린 것(이유별) */
  invalidEvents: Record<string, number>
  /** 같은 사건의 중복 기록(SIDEA · SIDEB 주행 명령 등) */
  duplicates: number
  /** 조회 API 요청 수(개발 로더는 0) */
  requests: number
  /** 페이지 경계에서 다시 받은 같은 행(조회 API) */
  pageDuplicates: number
  /** 받은 응답 본문 크기(UTF-8 byte, 전송 압축 전) */
  bytes: number
  ms: number
}

export interface SourceProgress {
  requests: number
  rows: number
  /** 지금 받는 묶음(예: 'SIDEA', 'MAIN_A 일시정지') */
  step: string
}

export interface SourceResult {
  outcome: LoadOutcome
  stats: SourceStats
  /** outcome이 complete가 아닐 때 사용자에게 보여 줄 이유 */
  message?: string
  /** 출처별 참고(예: 개발 서버가 줄인 상태 송신 수) */
  notes?: string[]
}

export interface PositionSource {
  readonly kind: 'dev' | 'stored'
  /** 화면에 보일 출처 설명(예: 실행 폴더 이름, 차량 · 구간) */
  readonly label: string
  /**
   * 시각순 · 중복 제거된 이벤트를 묶음으로 넘긴다. 묶음마다 onBatch를 기다리므로 받는 쪽이 그 사이 화면에 양보할 수 있다.
   * 결과가 complete일 때만 넘긴 묶음 전체가 요청 범위의 완전한 이력이다. 그 밖의 결과면 받는 쪽은 이미 받은 묶음도 버린다
   * (저장된 로그 출처는 끝까지 받은 뒤에만 묶음을 넘기고, 개발 로더는 받으면서 넘긴다).
   */
  stream(signal: AbortSignal, onBatch: (events: PositionEvent[]) => Promise<void> | void, onProgress?: (p: SourceProgress) => void): Promise<SourceResult>
}

export const emptyStats = (): SourceStats => ({ rows: 0, positionEvents: 0, invalidEvents: {}, duplicates: 0, requests: 0, pageDuplicates: 0, bytes: 0, ms: 0 })

/** 정렬된 이벤트를 묶음으로 넘긴다(개발 로더와 같은 크기). */
export const BATCH_SIZE = 5000
export async function emitInBatches(events: PositionEvent[], signal: AbortSignal, onBatch: (events: PositionEvent[]) => Promise<void> | void) {
  for (let i = 0; i < events.length; i += BATCH_SIZE) {
    if (signal.aborted) return false
    await onBatch(events.slice(i, i + BATCH_SIZE))
  }
  return !signal.aborted
}
