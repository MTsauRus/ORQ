// DSH-514 개발 서버 전용 SSE 실시간 출처. 실제 서버 API 대신 개발용 가짜 SSE 서버(scripts/live-sse-dev-server.ts)를
// Vite 프록시(/api/v1/live → VITE_LIVE_SSE_TARGET)로 거쳐 받는다 — 화면 쪽은 실제 서버가 생겼을 때와 같은 경로
// (SSE 전송 · 잠정 계약 v0.2 경로)를 그대로 지난다. 차량은 가짜 서버가 지어낸 것이라 저장 로그와 잇지 않는다.
// useLiveVehicles가 개발 서버 + VITE_LIVE_MOCK=sse일 때만 이 파일을 불러온다(운영 빌드에는 없다).
//   node scripts/live-sse-dev-server.ts & VITE_LIVE_MOCK=sse VITE_LIVE_SSE_TARGET=http://127.0.0.1:18710 npm run dev
import type { LiveStreamMessage } from './liveContract.ts'
import type { LiveTransport } from './liveFeed.ts'
import type { LiveSource } from './liveSession.ts'
import { SseLiveTransport } from './sseLiveTransport.ts'

/** 개발자 도구용 점검 값(window.__liveSse) — 받은 메시지 수 · Delta 도착 지연(받은 시각 − 서버 시각, 같은 PC라 시계가 같다) */
interface DevSseProbe {
  transport: SseLiveTransport
  opens: number
  closes: string[]
  messages: Record<LiveStreamMessage['type'], number>
  /** 최근 Delta 도착 지연(ms), 최대 500개 */
  deltaDelayMs: number[]
}

export const devSseLiveSource: LiveSource = {
  key: 'dev-sse',
  mock: true,
  logsLinked: false,
  create() {
    // 경로 · 해석은 실제 서버 연결과 같은 기본값(잠정 계약 v0.2). 개발용으로 다른 것은 프록시 대상(VITE_LIVE_SSE_TARGET)뿐
    const transport = new SseLiveTransport()
    const probe: DevSseProbe = { transport, opens: 0, closes: [], messages: { delta: 0, heartbeat: 0, 'resync-required': 0 }, deltaDelayMs: [] }
    const traced: LiveTransport = {
      open(h) {
        probe.opens++
        return transport.open({
          message(m) {
            probe.messages[m.type]++
            if (m.type === 'delta') {
              probe.deltaDelayMs.push(Date.now() - m.serverTime)
              if (probe.deltaDelayMs.length > 500) probe.deltaDelayMs.shift()
            }
            h.message(m)
          },
          closed(reason) {
            probe.closes.push(reason)
            h.closed(reason)
          },
        })
      },
      snapshot: (signal) => transport.snapshot(signal),
    }
    ;(globalThis as { __liveSse?: unknown }).__liveSse = probe
    return {
      transport: traced,
      dispose() {
        // 세션은 맵마다 따로 있을 수 있다 — 다른 세션이 이미 바꿔 둔 점검값은 지우지 않는다
        const g = globalThis as { __liveSse?: unknown }
        if (g.__liveSse === probe) delete g.__liveSse
      },
    }
  },
}

/**
 * DSH-531 개발용 발생기 브리지 출처(scripts/live-gen-bridge.ts, VITE_LIVE_MOCK=gen). 같은 SSE 경로지만 발생기 로그라 이벤트가 노드 통과 ·
 * 상태 송신(2초 줄임) 단위로 온다 — 표시 지연 없이 그리면 계산기가 다음 노드 앞에서 다음 이벤트를 기다려 차량이 멈칫멈칫한다.
 * 실제 서버 출처처럼 표시 지연을 자동으로 둔다(도착 지연의 p95 + 여유).
 */
export const devGenLiveSource: LiveSource = { ...devSseLiveSource, key: 'dev-gen', display: { mode: 'auto' } }
