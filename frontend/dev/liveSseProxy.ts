// DSH-514 개발 서버 전용: 실시간 위치 SSE(/api/v1/live, 잠정 계약 — 실제 서버 API 없음)를 개발용 가짜 SSE 서버로 넘기는 프록시 설정.
// Vite 개발 프록시는 상위 연결이 갑자기 끊겨도(소켓 끊김 · 프로세스 종료) 브라우저 쪽 응답을 닫지 않는다 —
// 직접 연결은 끊김을 곧바로 알지만 프록시 경유는 몰라 화면이 하트비트 끊김으로만 복구한다.
// 그래서 상위 응답이 끝나지 않은 채(complete = false) 닫히면 브라우저 쪽 응답도 끊는다. 정상으로 끝난 응답(SSE 종료 · JSON)은 그대로 전달된다.
// 시험: scripts/check-live-sse-proxy.ts
import type { ProxyOptions } from 'vite'

export function liveSseProxy(target: string): ProxyOptions {
  return {
    target,
    configure: (proxy) =>
      proxy.on('proxyRes', (upstream, _req, res) => {
        upstream.once('close', () => {
          if (!upstream.complete) res.destroy()
        })
      }),
  }
}
