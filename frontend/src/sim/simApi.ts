// QA-911 시뮬레이터 실행기 클라이언트. 같은 출처의 /sim 으로 부른다(개발 서버 Vite proxy → 127.0.0.1:18090).
// 실행기는 상태·줄 수·바이트만 돌려준다. 로그 원문은 오지 않는다.
// DSH-530: 요청은 공통 요청 계층(http/endpoints.ts — 재시도 없음)을 거친다. 요청 · 응답 모양은 http/types/sim.ts로 옮기고 여기서 다시 내보낸다.
import { ApiError } from '../http/client.ts'
import {
  callEndpoint, simCurrentRunEndpoint, simHealthEndpoint, simRunsEndpoint, simStartRunEndpoint, simStopRunEndpoint, type Endpoint,
} from '../http/endpoints.ts'
import type { RunParams, SimHealth, SimRun, StopRunResponse } from '../http/types/sim.ts'

export type { RunParams, RunState, SimHealth, SimProfile, SimRun } from '../http/types/sim.ts'

/**
 * 실행기 오류 규칙(예전과 같음): 연결 못 함(네트워크 · 시간 초과) → ApiError(0, RUNNER_UNREACHABLE),
 * JSON이 아닌 5xx(실행기가 꺼져 Vite proxy가 준 응답) → code RUNNER_UNREACHABLE, 그 밖의 오류 응답 → SimApiError(본문 전체를 extra로).
 * 취소는 그대로 던진다.
 */
async function call<Req, Res>(ep: Endpoint<Req, Res>, req: Req, signal?: AbortSignal): Promise<Res> {
  try {
    return await callEndpoint(ep, req, signal)
  } catch (err) {
    if (!(err instanceof ApiError) || err.kind === 'aborted' || err.kind === 'parse') throw err
    if (err.kind === 'network' || err.kind === 'timeout') throw new ApiError(0, 'RUNNER_UNREACHABLE', '실행기에 연결하지 못했습니다', err.kind, { cause: err })
    const parsed = err.body && typeof err.body === 'object' ? (err.body as Record<string, unknown>) : undefined
    const code = parsed === undefined && err.status >= 500 ? 'RUNNER_UNREACHABLE' : err.code
    throw new SimApiError(err.status, code, err.message, parsed ?? {})
  }
}

export class SimApiError extends ApiError {
  readonly extra: Record<string, unknown>

  constructor(status: number, code: string, message: string, extra: Record<string, unknown>) {
    super(status, code, message, 'http', { body: extra })
    this.extra = extra
  }
}

export function fetchHealth(signal?: AbortSignal): Promise<SimHealth> {
  return call(simHealthEndpoint, undefined, signal)
}

export function startRun(params: RunParams): Promise<SimRun> {
  return call(simStartRunEndpoint, params)
}

export async function fetchCurrentRun(signal?: AbortSignal): Promise<SimRun | null> {
  return (await call(simCurrentRunEndpoint, undefined, signal)).run
}

export async function fetchRuns(signal?: AbortSignal): Promise<SimRun[]> {
  return (await call(simRunsEndpoint, undefined, signal)).runs
}

export function stopRun(): Promise<StopRunResponse> {
  return call(simStopRunEndpoint, undefined)
}
