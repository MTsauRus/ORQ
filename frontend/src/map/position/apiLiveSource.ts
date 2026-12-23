// DSH-516 실시간 위치 API 출처 — 운영 빌드와 개발 서버의 기본 출처. 차량은 수집된 로그(시뮬레이터 · 현장 장비)에서 온 것이고 지어내지 않는다.
// 계약상 차량 ID = 로그 device_id라 차량별 최근 저장 로그 · 로그 조회 화면과 잇는다(logsLinked).
// DSH-530 전송: SSE(GET /api/v1/live/stream?snapshot=true — Snapshot이 스트림 첫 메시지라 api가 여러 대여도 같은 인스턴스)를 기본으로,
// 스트림이 열렸는데 아무것도 오지 않는 일이 이어지면(중간 프록시가 응답을 모아 둠 등) 1초 폴링(GET /api/v1/live/poll, FIX-1111)으로
// 넘어가고 1분마다 SSE를 다시 시도한다(fallbackLiveTransport.ts). 서버 쪽 문제(503 · 5xx)는 넘어가지 않고 재연결 간격만 늘린다.
// 연결 · 재연결 · 재동기화는 수신 모듈(LiveFeed)이 한다.
import { FallbackLiveTransport } from './fallbackLiveTransport.ts'
import type { LiveSource } from './liveSession.ts'

/** 폴링 묶음(1초)보다 짧게 늦추면 다음 묶음을 기다리는 동안 차량이 멈췄다 튄다(FIX-1111). SSE일 때도 같은 하한 — 전송이 바뀌어도 화면 시각이 튀지 않게 */
export const LIVE_MIN_DISPLAY_DELAY_MS = 1000

export const apiLiveSource: LiveSource = {
  key: 'live-api',
  logsLinked: true,
  display: { mode: 'auto', minMs: LIVE_MIN_DISPLAY_DELAY_MS },
  create() {
    return { transport: new FallbackLiveTransport() }
  },
}
