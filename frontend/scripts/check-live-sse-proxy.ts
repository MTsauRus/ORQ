// DSH-514 개발 프록시(dev/liveSseProxy.ts) 검사 — 실제 Vite 개발 서버 프록시 + 지어낸 SSE 상위 서버(127.0.0.1).
// 실행: node scripts/check-live-sse-proxy.ts (Vite 서버를 띄우므로 test:map에는 넣지 않았다 — 개발 프록시를 바꿀 때 실행)
// 확인: ① 상위 소켓이 갑자기 끊기면 프록시 경유 클라이언트도 곧 끊김을 안다 ② 정상 종료는 eof로 ③ 일반 JSON 응답은 잘리지 않는다
// 비교: 같은 상황에서 설정 없는 프록시(Vite 기본)가 끊김을 전달하는지 기록만 한다(Vite 동작이 바뀌어도 시험은 실패하지 않음).
import assert from 'node:assert/strict'
import { createServer as createHttpServer, type ServerResponse } from 'node:http'
import type { AddressInfo } from 'node:net'
import { fileURLToPath } from 'node:url'

import { createServer as createVite, type ProxyOptions, type ViteDevServer } from 'vite'

import { liveSseProxy } from '../dev/liveSseProxy.ts'
import { SseLiveTransport } from '../src/map/position/sseLiveTransport.ts'

let passed = 0
async function check(name: string, fn: () => Promise<void>) {
  await fn()
  passed++
  console.log(`ok - ${name}`)
}
const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms))

// ---------------------------------------------------------------- 지어낸 상위 서버
const streams = new Set<ServerResponse>()
const SNAPSHOT = { type: 'snapshot', streamId: 's', streamSeq: 0, serverTime: 1, vehicles: [], pad: 'x'.repeat(200_000) }
const upstream = createHttpServer((req, res) => {
  if (req.url === '/api/v1/live/snapshot') {
    const body = JSON.stringify(SNAPSHOT)
    res.writeHead(200, { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(body) })
    return res.end(body)
  }
  res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache' })
  const hb = () => res.write(`event: heartbeat\ndata: ${JSON.stringify({ type: 'heartbeat', streamId: 's', streamSeq: 0, serverTime: Date.now() })}\n\n`)
  hb()
  const timer = setInterval(hb, 100)
  streams.add(res)
  res.on('close', () => {
    clearInterval(timer)
    streams.delete(res)
  })
})
await new Promise<void>((r) => upstream.listen(0, '127.0.0.1', r))
const target = `http://127.0.0.1:${(upstream.address() as AddressInfo).port}`

async function vite(proxy: ProxyOptions): Promise<{ server: ViteDevServer; base: string }> {
  const server = await createVite({
    configFile: false,
    root: fileURLToPath(new URL('..', import.meta.url)),
    appType: 'custom',
    logLevel: 'silent',
    optimizeDeps: { noDiscovery: true, include: [] },
    server: { host: '127.0.0.1', port: 0, proxy: { '/api/v1/live': proxy } },
  })
  await server.listen()
  const addr = server.httpServer!.address() as AddressInfo
  return { server, base: `http://127.0.0.1:${addr.port}` }
}

/** 프록시 경유로 스트림을 열고, 상위에서 action을 한 뒤 closed가 오기까지(최대 waitMs) */
async function closeAfter(base: string, action: (r: ServerResponse) => void, waitMs = 2000): Promise<{ reason: string | null; ms: number; heartbeats: number }> {
  const t = new SseLiveTransport({ baseUrl: base })
  let reason: string | null = null
  let heartbeats = 0
  let at = 0
  const c = t.open({ message: () => heartbeats++, closed: (r) => (reason = r) })
  for (let i = 0; i < 100 && (streams.size === 0 || heartbeats < 2); i++) await sleep(20)
  assert.equal(streams.size, 1, '상위 스트림이 열리지 않음')
  at = Date.now()
  action([...streams][0])
  for (let i = 0; i < waitMs / 10 && reason === null; i++) await sleep(10)
  const ms = Date.now() - at
  c.close()
  for (let i = 0; i < 100 && streams.size > 0; i++) await sleep(10)
  return { reason, ms, heartbeats }
}

const fixed = await vite(liveSseProxy(target))
const plain = await vite({ target })

await check('상위 소켓이 갑자기 끊기면 프록시 경유 클라이언트도 1초 안에 closed(network)', async () => {
  const r = await closeAfter(fixed.base, (res) => res.socket?.destroy())
  assert.ok(r.heartbeats >= 2, '프록시가 이벤트를 흘려보내지 않음(버퍼링)')
  assert.equal(r.reason, 'network')
  assert.ok(r.ms < 1000, `${r.ms} ms`)
  console.log(`   끊김 전달 ${r.ms} ms`)
})

await check('정상 종료는 그대로 closed(eof)', async () => {
  const r = await closeAfter(fixed.base, (res) => res.end())
  assert.equal(r.reason, 'eof')
  assert.ok(r.ms < 1000, `${r.ms} ms`)
})

await check('일반 JSON 응답(Snapshot 약 200KB)은 잘리지 않고 그대로 온다', async () => {
  const snap = await new SseLiveTransport({ baseUrl: fixed.base }).snapshot(new AbortController().signal)
  assert.equal(snap.streamId, 's')
  const raw = await (await fetch(`${fixed.base}/api/v1/live/snapshot`)).text()
  assert.equal(raw, JSON.stringify(SNAPSHOT))
})

await check('같은 연결에서 여러 번 열고 닫아도 상위 연결이 남지 않는다', async () => {
  for (let i = 0; i < 5; i++) await closeAfter(fixed.base, (res) => (i % 2 ? res.end() : res.socket?.destroy()), 1000)
  assert.equal(streams.size, 0)
})

// 비교 기록(실패 조건 아님): 설정 없는 Vite 기본 프록시
const base = await closeAfter(plain.base, (res) => res.socket?.destroy(), 3000)
console.log(`   참고 — 설정 없는 Vite 기본 프록시: 상위 소켓 끊김 뒤 ${base.reason ? `${base.ms} ms에 closed(${base.reason})` : '3초 안에 끊김을 전달하지 않음'}`)

await fixed.server.close()
await plain.server.close()
upstream.closeAllConnections()
await new Promise<void>((r) => upstream.close(() => r()))
console.log(`\n${passed}개 통과`)
