// DSH-531 발생기 브리지 워커(live-gen-bridge.ts 가 띄운다). 받은 묶음(envelope NDJSON, gzip)을 풀어 위치 이벤트 · MAIN 상태 · 반송 포트만 뽑아 돌려준다.
// 상태(차량별 순번 · 줄이기)는 두지 않는다 — 메인이 묶음 순서대로 붙인다. 대수가 많으면 한 스레드로는 못 따라간다.
import { parentPort } from 'node:worker_threads'
import { gunzipSync } from 'node:zlib'

import { loadNames } from '../dev/loadNames.ts'
import { normalizeRecord, toEvent, type PositionEvent } from '../src/map/position/normalize.ts'
import { eventName, logEventName, logLogger, logValue } from '../src/schema/names.ts'

loadNames()

const WANTED = new Set(['SIDEA', 'SIDEB', 'MAIN_A'].map(logLogger))
const MAIN_SEQUENCE = logValue('MainTask')
/** 원문에 이 중 하나가 있어야 해석한다(normalize.ts 가 쓰는 위치 이벤트 + MAIN 상태 + 반송 명령) */
const WANTED_EVENTS = ['COM/UNIT_REPORT', 'MOT/GATE_CHECK', 'MOT/REACHED', 'MOT/HALT', 'MOT/MOVE_ORDER', 'MOT/ROUTE_PLAN', 'SEQ/LOCATE', 'SEQ/PHASE_SHIFT', 'TRF/LIFT_ORDER'].map((key) => `"ev":"${logEventName(key)}"`)

export interface BatchIn {
  id: number
  body: Uint8Array
}

export interface BatchOut {
  id: number
  /** [장비, 파일 종류, 위치 이벤트] — 묶음 안 순서 그대로 */
  events: [string, string, PositionEvent][]
  main: [string, string][]
  ports: [string, string][]
  envelopes: number
  skipped: number
  bad: number
}

function logTypeOf(source: string): string | null {
  const parts = source.replaceAll('\\', '/').split('/')
  const file = parts[parts.length - 1] ?? ''
  const parent = parts[parts.length - 2] ?? ''
  if (!file.endsWith('.jsonl')) return null
  const base = file.slice(0, -'.jsonl'.length)
  return /^[A-Z][A-Z0-9_]*_\d{8}_\d{2}$/.test(base) ? base.split('_')[0] : parent
}

parentPort!.on('message', (m: BatchIn) => {
  let buf = Buffer.from(m.body.buffer, m.body.byteOffset, m.body.byteLength)
  if (buf[0] === 0x1f && buf[1] === 0x8b) buf = gunzipSync(buf)
  const out: BatchOut = { id: m.id, events: [], main: [], ports: [], envelopes: 0, skipped: 0, bad: 0 }
  let n = 0
  for (const line of buf.toString('utf8').split('\n')) {
    if (!line.trim()) continue
    out.envelopes++
    let env: { device_id?: unknown; source?: unknown; raw?: unknown }
    try {
      env = JSON.parse(line)
    } catch {
      out.bad++
      continue
    }
    if (typeof env.device_id !== 'string' || typeof env.source !== 'string' || typeof env.raw !== 'string') {
      out.bad++
      continue
    }
    const logType = logTypeOf(env.source)
    const raw = env.raw
    if (!logType || !WANTED.has(logType) || !WANTED_EVENTS.some((e) => raw.includes(e))) {
      out.skipped++
      continue
    }
    let o: { time?: unknown; grp?: unknown; ev?: unknown; mth?: unknown; data?: unknown }
    try {
      o = JSON.parse(raw)
    } catch {
      out.bad++
      continue
    }
    if (typeof o.time !== 'string' || typeof o.grp !== 'string' || typeof o.ev !== 'string') continue
    const data = (o.data ?? null) as Record<string, unknown> | null
    const id = env.device_id
    const ev = eventName(o.grp, o.ev)
    if (o.grp === 'SEQ' && ev === 'PHASE_SHIFT') {
      const mth = typeof o.mth === 'string' ? o.mth : typeof data?.mth === 'string' ? data.mth : null
      const to = typeof data?.to === 'string' ? data.to : null
      if (mth === MAIN_SEQUENCE && to) out.main.push([id, to])
    }
    if (o.grp === 'TRF' && ev === 'LIFT_ORDER' && typeof data?.port_id === 'string') out.ports.push([id, data.port_id])
    const rec = { vehicleId: id, logType, time: o.time, grp: o.grp, ev: o.ev, data }
    const r = normalizeRecord(rec)
    if (!r.ok || !r.body) continue
    // 묶음 번호를 앞에 붙여 eventId 가 묶음 사이에서도 겹치지 않게
    const e = toEvent(rec, r.body, m.id * 1_000_000 + ++n)
    if (e) out.events.push([id, logType, e])
  }
  parentPort!.postMessage(out)
})
