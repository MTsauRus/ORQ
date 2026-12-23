// DSH-514 3.5단계 로컬 측정(실제 맵 · 시뮬레이터 로그, 저장소 밖 데이터): 읽기 → 파싱 → 정규화 · 중복 제거 → 타임라인(경로 복원) → 위치 계산을
// 단계별로 나눠 시간 · CPU · 메모리 · 처리량과 정확성 지표를 낸다. 출력은 건수 · 비율 · 시간뿐(번호 · 좌표 · 원문 없음). JSON 한 덩어리로 출력.
//   node --max-old-space-size=8192 --expose-gc scripts/bench-sim-scale.ts <RailMap JSON> <실행 폴더> [--drop-status]
import { createReadStream, readFileSync, statSync } from 'node:fs'
import { createInterface } from 'node:readline'

import { loadNames } from '../dev/loadNames.ts'
import { filesOf, readRun } from '../dev/simLogs.ts'
import { evaluatePositions, positionsAt } from '../src/map/position/estimator.ts'
import { normalizeRecord, sortAndDedupe, toEvent, type PositionEvent } from '../src/map/position/normalize.ts'
import { buildTimelines } from '../src/map/position/timeline.ts'
import { indexRailMap } from '../src/map/railMapIndex.ts'
import { parseRailMap } from '../src/map/validate.ts'

loadNames()

const [mapFile, runDir, ...opts] = process.argv.slice(2)
const dropStatus = opts.includes('--drop-status')
const gc = (globalThis as { gc?: () => void }).gc ?? (() => {})
const mb = (n: number) => Math.round(n / 1048576)
function mem() {
  gc()
  const m = process.memoryUsage()
  return { heapMB: mb(m.heapUsed), rssMB: mb(m.rss) }
}
async function stage<T>(fn: () => Promise<T> | T) {
  const c0 = process.cpuUsage()
  const t0 = performance.now()
  const value = await fn()
  const ms = performance.now() - t0
  const c = process.cpuUsage(c0)
  return { value, ms: Math.round(ms), cpuMs: Math.round((c.user + c.system) / 1000) }
}

const index = indexRailMap(parseRailMap(JSON.parse(readFileSync(mapFile, 'utf8'))))
const files = filesOf(runDir)
const out: Record<string, unknown> = { run: runDir.split('/').pop(), dropStatus, files: files.length }
out.bytes = files.reduce((s, f) => s + statSync(f.file).size, 0)
out.vehicleFolders = new Set(files.map((f) => f.vehicle)).size

// 1. 읽기(줄 나누기만)
const read = await stage(async () => {
  let lines = 0
  for (const f of files) for await (const _ of createInterface({ input: createReadStream(f.file, 'utf8'), crlfDelay: Infinity })) lines++
  return lines
})
out.read = { lines: read.value, ms: read.ms, cpuMs: read.cpuMs, linesPerSec: Math.round(read.value / (read.ms / 1000)) }

// 2 · 3. 읽기 + 파싱 + 정규화(중복 제거 전) — 파싱만 따로 잰 뒤 정규화 시간을 뺀다
const evTypes: Record<string, number> = {}
let timeReversals = 0
let invalid = 0
const parsed = await stage(async () => {
  const events: PositionEvent[] = []
  let seq = 0
  let parseMs = 0
  let normMs = 0
  for (const f of files) {
    let lastT = -Infinity
    for await (const line of createInterface({ input: createReadStream(f.file, 'utf8'), crlfDelay: Infinity })) {
      if (!line) continue
      seq++
      const p0 = performance.now()
      let o: { time?: string; grp?: string; ev?: string; data?: Record<string, unknown> }
      try {
        o = JSON.parse(line)
      } catch {
        invalid++
        continue
      }
      const p1 = performance.now()
      parseMs += p1 - p0
      if (typeof o.time !== 'string' || typeof o.grp !== 'string' || typeof o.ev !== 'string') {
        invalid++
        continue
      }
      const key = `${f.logType}:${o.grp}/${o.ev}`
      evTypes[key] = (evTypes[key] ?? 0) + 1
      const rec = { vehicleId: f.vehicle, logType: f.logType, time: o.time, grp: o.grp, ev: o.ev, data: o.data ?? null }
      const r = normalizeRecord(rec)
      if (r.ok && r.body) {
        const e = toEvent(rec, r.body, seq)
        if (e) {
          if (e.t < lastT) timeReversals++
          lastT = Math.max(lastT, e.t)
          if (!(dropStatus && e.k === 'status')) events.push(e)
        } else invalid++
      } else if (!r.ok) invalid++
      normMs += performance.now() - p1
    }
  }
  return { events, parseMs, normMs }
})
out.parseNormalize = {
  ms: parsed.ms,
  cpuMs: parsed.cpuMs,
  jsonParseMs: Math.round(parsed.value.parseMs),
  normalizeMs: Math.round(parsed.value.normMs),
  positionEvents: parsed.value.events.length,
  invalidLines: invalid,
  timeReversalsWithinFile: timeReversals,
  ...mem(),
}
// 이벤트 종류별 건수(위치 관련만 + 전체 합)
const posKinds = ['SIDEA:COM/UNIT_REPORT', 'SIDEA:MOT/GATE_CHECK', 'SIDEA:MOT/MOVE_ORDER', 'SIDEB:MOT/MOVE_ORDER', 'SIDEA:MOT/REACHED', 'SIDEA:MOT/ROUTE_PLAN', 'SIDEA:SEQ/LOCATE', 'MAIN_A:MOT/HALT']
out.eventTypes = Object.fromEntries(posKinds.map((k) => [k, evTypes[k] ?? 0]))
out.eventTypesTotal = Object.values(evTypes).reduce((a, b) => a + b, 0)

// 3. 정렬 · 중복 제거
const dd = await stage(() => sortAndDedupe(parsed.value.events))
out.dedupe = { ms: dd.ms, cpuMs: dd.cpuMs, duplicates: dd.value.duplicates, after: dd.value.events.length }
parsed.value.events.length = 0
out.vehiclesInEvents = new Set(dd.value.events.map((e) => e.v)).size

// 4 · 5. 타임라인 + 경로 복원
const profile = { routeMs: 0, routeCalls: 0 }
const tlb = await stage(() => buildTimelines(index, dd.value.events, profile))
const { timelines, summary } = tlb.value
out.timeline = {
  ms: tlb.ms,
  cpuMs: tlb.cpuMs,
  routeMs: Math.round(profile.routeMs),
  routeCalls: profile.routeCalls,
  eventsPerSec: Math.round(dd.value.events.length / (tlb.ms / 1000)),
  vehicles: summary.vehicles,
  anchors: summary.anchors,
  unknownRefs: summary.unknownRefs,
  staleDropped: summary.staleDropped,
  spanSec: Math.round((summary.end - summary.start) / 1000),
  ...mem(),
}
const anchorSources: Record<string, number> = {}
for (const tl of timelines.values()) for (const a of tl.anchors) anchorSources[a.source] = (anchorSources[a.source] ?? 0) + 1
out.anchorSources = anchorSources

// 6. 위치 정확성(1초 표본) · 경로 출처
const ev = await stage(() => evaluatePositions(index, timelines.values(), summary.start, summary.end, 1000))
const s = ev.value
const pairTotal = Object.values(s.pairs).reduce((a, b) => a + b, 0)
const pairFail = Object.entries(s.pairs).filter(([k]) => k.startsWith('fail') || k === 'none').reduce((a, [, v]) => a + v, 0)
const pct = (n: number, d: number) => (d ? Number(((n / d) * 100).toFixed(2)) : 0)
out.accuracy = {
  pairs: pairTotal,
  restoredPct: pct(pairTotal - pairFail, pairTotal),
  bySourcePct: Object.fromEntries(Object.entries(s.pairs).map(([k, v]) => [k, pct(v, pairTotal)])),
  samples: s.samples,
  observedPct: pct(s.observed, s.samples),
  estimatedPct: pct(s.estimated, s.samples),
  held: s.held,
  offRail: s.offRail,
  statesPct: Object.fromEntries(Object.entries(s.states).map(([k, v]) => [k, pct(v, s.samples)])),
  evalMs: ev.ms,
}

// 7. 시각별 위치 계산: 연속 재생(프레임 간격 16ms × 10배속)과 임의 탐색
const list = [...timelines.values()]
const frames: number[] = []
let t = summary.start
let shown = 0
for (let k = 0; k < 600; k++) {
  const f0 = performance.now()
  shown = positionsAt(index, list, t).length
  frames.push(performance.now() - f0)
  t += 160
}
const seeks: number[] = []
for (let k = 0; k < 300; k++) {
  const tt = summary.start + Math.random() * (summary.end - summary.start)
  const f0 = performance.now()
  positionsAt(index, list, tt)
  seeks.push(performance.now() - f0)
}
const q = (a: number[], p: number) => Number([...a].sort((x, y) => x - y)[Math.min(a.length - 1, Math.floor(a.length * p))].toFixed(3))
out.positions = { vehiclesShownMid: shown, frameMsMean: Number((frames.reduce((a, b) => a + b, 0) / frames.length).toFixed(3)), frameMsP95: q(frames, 0.95), frameMsP99: q(frames, 0.99), seekMsP95: q(seeks, 0.95), seekMsMax: q(seeks, 1) }

// 개발 로더 경로(상태 송신 줄임 포함) 전체 시간
if (!dropStatus) {
  const dev = await stage(() => readRun(runDir, true))
  let jsonBytes: number | string
  try {
    jsonBytes = JSON.stringify(dev.value.events).length
  } catch {
    jsonBytes = "too large"
  }
  out.devLoader = { ms: dev.ms, cpuMs: dev.cpuMs, events: dev.value.events.length, jsonBytes }
}
out.mem = mem()
console.log(JSON.stringify(out))
