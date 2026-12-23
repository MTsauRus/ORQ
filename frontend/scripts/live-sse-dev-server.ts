// DSH-514 개발용 가짜 실시간 위치 SSE 서버(실제 서버 API가 아니다 — 잠정 계약 v0.2 흉내).
// 시험용 FakeLiveSseServer(live-sse-fake-server.ts)를 실제 시간(0.2초 틱)으로 돌려, 개발 서버의 화면이
// SSE 전송(sseLiveTransport.ts) · Vite 프록시를 거쳐 차량을 받게 한다. 차량 · 이벤트는 모두 지어낸 것이고,
// 맵은 백엔드의 /api/v1/map에서 받아 그 위에서 돌린다(data/ 파일을 읽거나 복사하지 않는다).
//
//   node scripts/live-sse-dev-server.ts [--port 18710] [--vehicles 200] [--map-url http://127.0.0.1:18080/api/v1/map] [--seed 1]
//   VITE_LIVE_MOCK=sse VITE_LIVE_SSE_TARGET=http://127.0.0.1:18710 npm run dev
//
// 점검 · 장애 흉내(개발자용, 포트 + 1): GET /stats · /drop(소켓 끊김) · /end(정상 종료) · /restart(새 streamId) · /mute?on=1|0
import { createServer } from 'node:http'
import { parseArgs } from 'node:util'

import { indexRailMap } from '../src/map/railMapIndex.ts'
import { parseRailMap } from '../src/map/validate.ts'
import { FakeLiveSseServer } from './live-sse-fake-server.ts'
import { TICK_MS } from './live-mock.ts'

const { values: args } = parseArgs({
  options: {
    port: { type: 'string', default: '18710' },
    vehicles: { type: 'string', default: '200' },
    'map-url': { type: 'string', default: `${process.env.VITE_API_TARGET ?? 'http://127.0.0.1:18080'}/api/v1/map` },
    seed: { type: 'string', default: '1' },
  },
})
const port = Number(args.port)
if (!Number.isInteger(port) || port < 1 || port > 65534) throw new Error(`--port는 1 ~ 65534 정수여야 합니다(점검 포트가 +1): ${args.port}`)
const count = Math.max(1, Math.min(5000, Number(args.vehicles) || 200))

const res = await fetch(args['map-url'])
if (!res.ok) throw new Error(`맵을 받지 못했습니다(HTTP ${res.status}): ${args['map-url']}`)
const index = indexRailMap(parseRailMap(await res.json()))
const server = new FakeLiveSseServer(index, count, Number(args.seed) || 1, `dev-sse-${Date.now().toString(36)}`)

/** 서버 시각을 지금 시각에 맞춘다(받는 쪽의 서버 시각 추정 · 무수신 판단이 실제 시간과 맞게). 이력은 0.2초 × 10틱만 */
function align() {
  server.live.keepLog = false
  server.live.now = Date.now() - 10 * TICK_MS
}
align()
/** 타이머가 늦게 불리면 밀린 틱을 한꺼번에 돌려 따라잡는다(한 번에 최대 50틱) — devLiveSource와 같은 방식 */
const catchUp = () => {
  for (let i = 0; i < 50 && server.live.now + TICK_MS <= Date.now(); i++) server.tick()
}
catchUp()
setInterval(catchUp, TICK_MS)

const base = await server.listen(port)

const control = createServer((req, res) => {
  const url = new URL(req.url ?? '/', 'http://x')
  const ok = (body: unknown) => {
    res.writeHead(200, { 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*' })
    res.end(JSON.stringify(body))
  }
  switch (url.pathname) {
    case '/stats':
      return ok({
        streamId: server.live.streamId,
        streamSeq: server.live.streamSeq,
        vehicles: count,
        clients: server.clients.size,
        maxConcurrent: server.maxConcurrent,
        streamOpens: server.streamOpens,
        snapshotRequests: server.snapshotRequests,
        serverLagMs: Date.now() - server.live.now,
        requests: server.requests.slice(-20),
      })
    case '/drop':
      server.dropConnections()
      return ok({ dropped: true })
    case '/end':
      server.endConnections()
      return ok({ ended: true })
    case '/restart':
      // 새 streamId · 새 차량 상태로. 시각을 0.2초 × 10틱 전으로 되돌리므로 다음 따라잡기에서 10틱을 한꺼번에 보낸다(의도 — 처음 실행과 같은 이력)
      server.restart()
      align()
      return ok({ streamId: server.live.streamId })
    case '/mute':
      server.faults.mute = url.searchParams.get('on') !== '0'
      return ok({ mute: server.faults.mute })
    default:
      res.writeHead(404).end()
  }
})
await new Promise<void>((r) => control.listen(port + 1, '127.0.0.1', r))

console.log(`가짜 실시간 위치 SSE 서버(개발용, 지어낸 차량 ${count}대): ${base}/api/v1/live/{stream,snapshot}`)
console.log(`맵: ${args['map-url']} · 노드 ${index.map.nodes.length} · 링크 ${index.map.links.length}`)
console.log(`점검: http://127.0.0.1:${port + 1}/stats · /drop · /end · /restart · /mute?on=1|0`)
