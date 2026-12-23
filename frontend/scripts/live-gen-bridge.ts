// DSH-531 개발용 발생기 → 화면 직결 브리지(실제 서버가 아니다). OHT 로그 발생기(ohtsim-rs, 레포 밖)의 `--http` 출력(Fluent Bit 모양 NDJSON
// envelope, gzip)을 바로 받아 화면의 실시간 위치 계약(잠정 v0.2 SSE — Snapshot 먼저 · Delta 0.2초 · 하트비트)과 MAIN 상태로 바꿔 준다.
// ingest · Kafka · 저장 · ClickHouse 를 거치지 않아 한 PC 에서 발생기 수백 대를 띄워도 화면이 밀리지 않는다(로컬 compose ingest 가
// 맵 모드에서 INGEST_BUSY 503 · 메모리 한계로 밀린 적이 있다).
// 로그 원문은 메모리에서 위치 이벤트로만 바꾸고 파일로 쓰거나 내보내지 않는다(대외비 — 차량 ID · 노드 번호 · 시각만 나간다).
//
//   node scripts/live-gen-bridge.ts [--port 18720] [--workers N] [--status-thin-ms 0]
//   해석은 워커 스레드 N 개(live-gen-bridge-worker.ts)가 나눠 한다 — 대수가 많으면 한 스레드로는 밀린다
//   VITE_API_TARGET=… VITE_LIVE_MOCK=gen VITE_LIVE_SSE_TARGET=http://127.0.0.1:18720 npm run dev   → #/tour
//
// 경로: POST /api/v1/logs(envelope NDJSON, gzip 또는 평문) · GET /api/v1/live/stream[?snapshot=true](SSE) · GET /api/v1/live/snapshot · GET /api/v1/live/main-states(JSON) · GET /api/v1/live/transfer-ports(차량 → 반송 포트 이름)
// · GET /stats(받은 줄 · 이벤트 수, 점검용)
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http'
import { availableParallelism } from 'node:os'
import { parseArgs } from 'node:util'
import { Worker } from 'node:worker_threads'

import type { LiveDelta, LiveSnapshot, LiveWireEvent, LiveWireVehicle } from '../src/map/position/liveContract.ts'
import type { PositionEvent } from '../src/map/position/normalize.ts'
import type { BatchIn, BatchOut } from './live-gen-bridge-worker.ts'

const { values: args } = parseArgs({
  options: {
    port: { type: 'string', default: '18720' },
    'status-thin-ms': { type: 'string', default: '0' },
    workers: { type: 'string', default: String(Math.max(2, Math.min(6, availableParallelism() - 2))) },
  },
})
const port = Number(args.port)
const TICK_MS = 200
const HEARTBEAT_MS = 5000
/** 차량별 Snapshot 에 넣는 최근 이벤트 상한(마지막 상태 송신부터) */
const SNAPSHOT_EVENTS = 64
/** 상태 송신을 이 간격(ms, --status-thin-ms)보다 촘촘하면 줄인다(다음 노드 · 목적지 · 정지가 바뀌면 남김). 기본 0(줄이지 않음) — 2초로 줄이면 속도 변화가
 * 늦게 반영돼 화면 차량이 빨라졌다 느려졌다 하는 구간이 늘었다 */
const STATUS_THIN_MS = Number(args['status-thin-ms'])
const HEARD_THIN_MS = 2000

interface VehicleState {
  seq: number
  lastEventTime: number
  /** 마지막 상태 송신부터의 이벤트(Snapshot 용) */
  recent: LiveWireEvent[]
  lastStatus: { t: number; key: string } | null
  lastHeard: number
}

const vehicles = new Map<string, VehicleState>()
const mainStates = new Map<string, string>()
/** 차량 → 마지막 반송 명령(TRF/LIFT_ORDER)의 포트 이름(맵 모드면 맵 Port 시트 이름) — 화면이 이재 포트를 정확히 고르게 */
const transferPorts = new Map<string, string>()
let pending: LiveWireEvent[] = []
const streamId = `gen-bridge-${Date.now()}`
let streamSeq = 0
const stats = { requests: 0, inflight: 0, envelopes: 0, skipped: 0, badEnvelopes: 0, positionEvents: 0, thinned: 0, mainChanges: 0, clients: 0 }

function toWire(e: PositionEvent, seq: number, source: string): LiveWireEvent | null {
  const base = { eventId: `${e.v}|${e.src}|${e.seq}`, deviceId: e.v, seq, eventTime: e.t, source }
  switch (e.k) {
    case 'status':
      return { ...base, kind: 'status', curNode: e.cur, nextNode: e.next, remainMm: e.remain, speedMmS: e.vel, destNode: e.dest }
    case 'through':
      return { ...base, kind: 'through', linkId: e.link, fromNode: e.from, toNode: e.to }
    case 'arrival':
      return { ...base, kind: 'arrival', node: e.node }
    case 'at-node':
      return { ...base, kind: 'at-node', node: e.node }
    case 'go':
      return { ...base, kind: 'go', fromNode: e.from, toNode: e.to, stopNode: e.stop }
    case 'path':
      return { ...base, kind: 'path', nodes: e.nodes }
    case 'pass-wait':
      return { ...base, kind: 'pass-wait', linkId: e.link, node: e.node, by: e.by, holder: e.holder, zcu: e.zcu }
    case 'pass-ok':
      return { ...base, kind: 'pass-ok', linkId: e.link, node: e.node, waitMs: e.waitMs }
    case 'heard':
      return { ...base, kind: 'heard' }
    default:
      return null
  }
}

/** 워커가 뽑은 위치 이벤트 하나를 차량 상태에 붙인다(묶음 순서대로 — 차량별 순번 · 줄이기 · Snapshot 은 메인만) */
function apply(deviceId: string, logType: string, e: PositionEvent) {
  let v = vehicles.get(deviceId)
  if (!v) {
    v = { seq: 0, lastEventTime: 0, recent: [], lastStatus: null, lastHeard: 0 }
    vehicles.set(deviceId, v)
  }
  // 상태 송신 줄이기(같은 내용이면 2초에 하나), 줄인 줄은 '수신' 기록(2초에 하나)으로
  let ev: PositionEvent = e
  if (e.k === 'status') {
    const key = `${e.cur}|${e.next}|${e.dest}|${(e.vel ?? 0) > 0}`
    if (v.lastStatus && v.lastStatus.key === key && e.t - v.lastStatus.t < STATUS_THIN_MS && e.t >= v.lastStatus.t) {
      stats.thinned++
      if (e.t - v.lastHeard < HEARD_THIN_MS) return
      ev = { k: 'heard', v: e.v, t: e.t, src: e.src, seq: e.seq }
    } else v.lastStatus = { t: e.t, key }
  } else if (e.k === 'heard') {
    if (e.t - v.lastHeard < HEARD_THIN_MS) return
  }
  const wire = toWire(ev, ++v.seq, logType)
  if (!wire) return
  stats.positionEvents++
  v.lastEventTime = Math.max(v.lastEventTime, wire.eventTime)
  if (wire.kind === 'heard') v.lastHeard = wire.eventTime
  if (wire.kind === 'status') v.recent = [wire]
  else if (wire.kind !== 'heard') {
    v.recent.push(wire)
    if (v.recent.length > SNAPSHOT_EVENTS) v.recent.splice(1, v.recent.length - SNAPSHOT_EVENTS)
  }
  pending.push(wire)
}

function readBody(req: IncomingMessage): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = []
    req.on('data', (c: Buffer) => chunks.push(c))
    req.on('end', () => resolve(Buffer.concat(chunks)))
    req.on('error', reject)
  })
}

// 해석은 워커 여럿이 나눠 하고(묶음마다 돌아가며), 결과는 묶음 번호 순서대로 붙인다(같은 차량 이벤트가 뒤섞이지 않게)
const pool = Array.from({ length: Number(args.workers) }, () => new Worker(new URL('./live-gen-bridge-worker.ts', import.meta.url)))
let nextBatch = 0
let nextApply = 0
const done = new Map<number, BatchOut>()
let inflight = 0
for (const w of pool) {
  w.on('message', (out: BatchOut) => {
    inflight--
    done.set(out.id, out)
    while (done.has(nextApply)) {
      const r = done.get(nextApply)!
      done.delete(nextApply)
      nextApply++
      stats.envelopes += r.envelopes
      stats.skipped += r.skipped
      stats.badEnvelopes += r.bad
      for (const [id, to] of r.main) {
        if (mainStates.get(id) !== to) stats.mainChanges++
        mainStates.set(id, to)
      }
      for (const [id, port] of r.ports) transferPorts.set(id, port)
      for (const [id, logType, e] of r.events) apply(id, logType, e)
    }
  })
}

async function ingest(req: IncomingMessage, res: ServerResponse) {
  stats.requests++
  const body = await readBody(req)
  // 받았다고 먼저 답한다 — 발생기는 답을 받아야 다음 묶음을 보낸다
  res.writeHead(200, { 'content-type': 'application/json' })
  res.end('{"accepted":true}')
  const id = nextBatch++
  inflight++
  stats.inflight = inflight
  const msg: BatchIn = { id, body: new Uint8Array(body.buffer, body.byteOffset, body.byteLength) }
  pool[id % pool.length].postMessage(msg)
}

const clients = new Set<ServerResponse>()

function snapshot(): LiveSnapshot {
  const list: LiveWireVehicle[] = []
  for (const [deviceId, v] of vehicles) list.push({ deviceId, seq: v.seq, lastEventTime: v.lastEventTime, events: v.recent.slice() })
  return { type: 'snapshot', streamId, streamSeq, serverTime: Date.now(), vehicles: list }
}

function sse(res: ServerResponse, type: string, body: unknown) {
  res.write(`event:${type}\ndata:${JSON.stringify(body)}\n\n`)
}

function stream(req: IncomingMessage, res: ServerResponse, inlineSnapshot: boolean) {
  res.writeHead(200, { 'content-type': 'text/event-stream', 'cache-control': 'no-store', connection: 'keep-alive', 'x-accel-buffering': 'no' })
  // ?snapshot=true 면 첫 메시지가 Snapshot(DSH-530), 아니면 화면이 GET /api/v1/live/snapshot 으로 따로 받는다(옛 방식 — 개발 SSE 출처 기본)
  if (inlineSnapshot) sse(res, 'snapshot', snapshot())
  else sse(res, 'heartbeat', { type: 'heartbeat', streamId, streamSeq, serverTime: Date.now() })
  clients.add(res)
  stats.clients = clients.size
  req.on('close', () => {
    clients.delete(res)
    stats.clients = clients.size
  })
}

// 0.2초마다 모인 이벤트를 Delta 하나로, 이벤트가 없으면 5초마다 하트비트
let lastSent = Date.now()
setInterval(() => {
  const now = Date.now()
  if (pending.length) {
    const events = pending
    pending = []
    streamSeq++
    const d: LiveDelta = { type: 'delta', streamId, streamSeq, serverTime: now, events }
    for (const c of clients) sse(c, 'delta', d)
    lastSent = now
  } else if (now - lastSent >= HEARTBEAT_MS) {
    for (const c of clients) sse(c, 'heartbeat', { type: 'heartbeat', streamId, streamSeq, serverTime: now })
    lastSent = now
  }
}, TICK_MS)

createServer((req, res) => {
  const url = new URL(req.url ?? '/', 'http://bridge')
  if (req.method === 'POST' && url.pathname === '/api/v1/logs') {
    ingest(req, res).catch(() => {
      res.writeHead(400)
      res.end()
    })
    return
  }
  if (req.method === 'GET' && url.pathname === '/api/v1/live/stream') return stream(req, res, url.searchParams.get('snapshot') === 'true')
  if (req.method === 'GET' && url.pathname === '/api/v1/live/snapshot') {
    res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' })
    res.end(JSON.stringify(snapshot()))
    return
  }
  if (req.method === 'GET' && url.pathname === '/api/v1/live/main-states') {
    res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' })
    res.end(JSON.stringify(Object.fromEntries(mainStates)))
    return
  }
  if (req.method === 'GET' && url.pathname === '/api/v1/live/transfer-ports') {
    res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' })
    res.end(JSON.stringify(Object.fromEntries(transferPorts)))
    return
  }
  if (req.method === 'GET' && url.pathname === '/stats') {
    res.writeHead(200, { 'content-type': 'application/json' })
    res.end(JSON.stringify({ ...stats, inflight, workers: pool.length, vehicles: vehicles.size, streamSeq }))
    return
  }
  res.writeHead(404, { 'content-type': 'application/json' })
  res.end('{"error":"NOT_FOUND"}')
}).listen(port, '127.0.0.1', () => console.log(`gen bridge on http://127.0.0.1:${port}`))
