// DSH-524 로그 레벨 표시 규칙(화면 공통). 결과 표 · 기기 상세 최근 로그 · 전체 기기 상태는 레벨을 맨 앞에 색 배지로.
// 런타임 import 없음(Node 시험 — scripts/check-log-filters.ts).

export type LevelTone = 'fatal' | 'error' | 'warn' | 'info' | 'debug' | 'none'

/** 레벨 문자열 → 색 이름(대소문자 무시). 모르는 레벨 · 빈 값은 none(회색) */
export function levelTone(level: string | null | undefined): LevelTone {
  switch ((level ?? '').trim().toUpperCase()) {
    case 'FATAL':
      return 'fatal'
    case 'ERROR':
      return 'error'
    case 'WARN':
    case 'WARNING':
      return 'warn'
    case 'INFO':
      return 'info'
    case 'DEBUG':
    case 'TRACE':
      return 'debug'
    default:
      return 'none'
  }
}

