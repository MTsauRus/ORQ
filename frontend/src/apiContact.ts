// DSH-524 사이드바 '조회 API' 상태: 로그 조회 · 오류 모아보기(각자 contact) 말고도, 화면이 주기적으로 부르는 조회
// (전체 기기 상태 표 /api/v1/devices — 5초)의 응답을 여기 모아 알린다. App 이 셋 중 가장 최근 것을 보인다.
import { ApiError } from './api'
import type { ApiContact } from './pages/useLogSearch'

let last: ApiContact | null = null
const listeners = new Set<() => void>()

/** 조회 API 응답을 받음(성공) · 실패. 4xx 는 서버가 응답한 것이므로 정상으로 본다(로그 조회와 같은 규칙) */
export function reportApiContact(result: { ok: true } | { error: unknown }): void {
  const ok = 'ok' in result || (result.error instanceof ApiError && result.error.status > 0 && result.error.status < 500)
  last = { ok, at: new Date() }
  for (const fn of listeners) fn()
}

export function getApiContact(): ApiContact | null {
  return last
}

export function subscribeApiContact(fn: () => void): () => void {
  listeners.add(fn)
  return () => listeners.delete(fn)
}
