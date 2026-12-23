// DSH-530 QA-911 시뮬레이터 실행기(/sim/v1, 개발 서버 전용) 요청 · 응답 모양(손으로 쓴 타입). 예전 위치(sim/simApi.ts)에서 다시 내보낸다.
// 실행기는 상태 · 줄 수 · 바이트만 돌려준다. 로그 원문은 오지 않는다. 런타임 코드 없음.

export type SimProfile = 'peak' | 'daily' | 'idle'
export type RunState = 'running' | 'finished' | 'stopped' | 'failed'

export interface SimHealth {
  available: boolean
  version: string | null
  mapAvailable: boolean
  deviceId: string
  maxVehicles: number
  profiles: SimProfile[]
  speeds: number[]
  durationSec: { min: number; max: number }
  marginSec: number
}

export interface RunParams {
  vehicles: number
  profile: SimProfile
  speed: number
  durationSec: number
  seed: number
  map: boolean
  extraEvents: boolean
}

export interface SimRun {
  runId: string
  state: RunState
  /** runner_restart · disk_low · exit_<코드> */
  reason: string | null
  deviceId: string
  params: RunParams
  ohtsimVersion: string
  startedAt: string
  endedAt: string | null
  exitCode: number | null
  /** 발생기에 준 시작 시각(UTC) */
  simStart: string
  /** 이 실행의 로그가 들어갈 event_time 구간 [from, to), UTC */
  window: { from: string; to: string }
  /**
   * 발생기 자체 집계. 실행 중에는 발생기가 내는 누적 줄 수(progress), 끝나면 파일 종류별 종료 집계의 합(summary).
   * 실행기는 로그 파일을 읽지 않는다. 출력 형식을 못 알아보면 null.
   */
  progress: {
    lines: number | null
    mb: number | null
    source: 'progress' | 'summary' | null
    byFile: Record<string, number> | null
    updatedAt: string
  }
}

/** GET /sim/v1/runs/current */
export interface CurrentRunResponse {
  run: SimRun | null
}

/** GET /sim/v1/runs */
export interface RunsResponse {
  runs: SimRun[]
}

/** POST /sim/v1/runs/current/stop */
export interface StopRunResponse {
  runId: string
  state: 'stopping'
}
