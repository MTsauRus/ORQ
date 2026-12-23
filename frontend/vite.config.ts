import react from '@vitejs/plugin-react'
import { fileURLToPath } from 'node:url'
import { defineConfig } from 'vite'

import { liveSseProxy } from './dev/liveSseProxy.ts'
import { schemaPlugin } from './dev/schemaPlugin.ts'
import { simLogsPlugin } from './dev/simLogsPlugin.ts'

// https://vite.dev/config/
// 개발 서버는 /api 를 수집 서버로 넘긴다. 기본값은 infra/compose.prototype.yml 의 backend loopback 포트.
// 호스트에서 bootRun 했다면 VITE_API_TARGET=http://127.0.0.1:8080 npm run dev
// /sim 은 QA-911 시뮬레이터 실행기(infra/compose.sim.yml, 개발 서버 전용). LB 로 띄웠다면 VITE_API_TARGET=http://127.0.0.1:18000
// DSH-514: 개발 서버만 data/ 아래 시뮬레이터 로그를 차량 재생용 위치 이벤트로 준다(/__dev/*, 운영 빌드에는 없음)
// DSH-516: /api/v1/live(실시간 위치 SSE · Snapshot)는 기본으로 VITE_API_TARGET의 서버 실시간 API로 간다. VITE_LIVE_SSE_TARGET을 주면 그쪽으로
//   (개발용 가짜 SSE 서버 scripts/live-sse-dev-server.ts 등). 규칙은 앞에서부터 맞추므로 /api보다 먼저 둔다.
//   상위 연결이 갑자기 끊기면 브라우저 쪽도 끊도록 dev/liveSseProxy.ts에서 설정한다(개발 프록시 기본 동작은 끊김을 전달하지 않음)
const apiTarget = process.env.VITE_API_TARGET ?? 'http://127.0.0.1:18080'
const liveSseTarget = process.env.VITE_LIVE_SSE_TARGET ?? apiTarget
if (process.env.VITE_LIVE_MOCK === 'sse' && !process.env.VITE_LIVE_SSE_TARGET) {
  console.warn('[DSH-514] VITE_LIVE_MOCK=sse인데 VITE_LIVE_SSE_TARGET이 없습니다 — 가짜 SSE 서버가 아니라 API 서버의 실시간 위치로 갑니다.')
}

// 실제 로그 스키마 폴더(추적하지 않음). 없으면 저장소의 샘플 스키마로 빌드한다.
const schemaDir = process.env.OHT_SCHEMA_DIR || fileURLToPath(new URL('../data/schema', import.meta.url))

export default defineConfig({
  worker: { plugins: () => [schemaPlugin(schemaDir)] },
  plugins: [schemaPlugin(schemaDir), react(), simLogsPlugin(fileURLToPath(new URL('../data', import.meta.url)))],
  server: {
    fs: { allow: [fileURLToPath(new URL('.', import.meta.url)), schemaDir] },
    proxy: {
      // 정규식 키: /api/v1/live와 그 아래만(/api/v1/liveX 같은 다른 경로는 /api로)
      '^/api/v1/live(/|$)': liveSseProxy(liveSseTarget),
      '/api': apiTarget,
      '/sim': process.env.VITE_SIM_TARGET ?? 'http://127.0.0.1:18090',
    },
  },
})
