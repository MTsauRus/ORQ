// DSH-514 F4 — 실시간 위치 이벤트 축소 실험(로컬 전용: 실제 맵 · 시뮬레이터 로그가 data/ 아래 있을 때). 출력은 건수 · 비율 · mm뿐(원문 · 번호 · 좌표 없음).
//   node --max-old-space-size=8192 scripts/f4-reduction-experiment.ts --run=<실행 폴더> --map=<map.json | http URL> --out=<결과.jsonl>
//        [--truth=<참값 csv>] [--only=<실행 이름 정규식>] [--seeds=5]
// 흐름: 모든 log_type 줄 읽기 → 차량별 (시각, 파일, 줄) 순 → toWireEvents(d3 끔) = 서버 입력
//      → 실행마다 ReplayServer(지연 → D3 → 축소 → seq → 200ms Delta) → LiveFeed(가짜 시계) → 100ms 격자 표본
//      → 기준선(축소 · 지연 없음) 표본과 같은 시각끼리 비교. 설계: 개인 문서 F4_이벤트축소_실험설계.md, 결과: docs/impl/DSH-514_실제_레일_맵/result.md
import { createHash } from 'node:crypto'
import { appendFileSync, lstatSync, readdirSync, readFileSync, writeFileSync } from 'node:fs'
import path from 'node:path'

import type { LiveWireEvent } from '../src/map/position/liveContract.ts'
import { LiveFeed } from '../src/map/position/liveFeed.ts'
import type { LivePosition } from '../src/map/position/live.ts'
import { rng } from '../src/map/position/liveMock.ts'
import { resolvePlace, type MapPlace } from '../src/map/position/model.ts'
import { indexRailMap, linkKey, pointOnLink, type RailMapIndex } from '../src/map/railMapIndex.ts'
import { parseRailMap } from '../src/map/validate.ts'
import { describePolicy, NO_REDUCTION, VehicleReducer, type ReductionPolicy } from './live-contract/reduce.ts'
import { describeDelay, driveReplay, ReplayServer, type DelayModel, type VehicleInput } from './live-contract/replay.ts'
import { toWireEvents, type InputLine } from './live-contract/toWire.ts'

// ---------------------------------------------------------------- 인자
const args = new Map(process.argv.slice(2).map((a) => [a.replace(/^--/, '').split('=')[0], a.includes('=') ? a.slice(a.indexOf('=') + 1) : 'true']))
const runDir = args.get('run')
const mapArg = args.get('map')
const outFile = args.get('out')
if (!runDir || !mapArg || !outFile) {
  console.error('usage: node scripts/f4-reduction-experiment.ts --run=<dir> --map=<map.json|url> --out=<result.jsonl> [--truth=<csv>] [--only=<regex>] [--seeds=5]')
  process.exit(2)
}
if (!path.relative(path.resolve(runDir), path.resolve(outFile)).startsWith('..')) {
  console.error('--out은 입력 실행 폴더 밖이어야 합니다(원본 로그 폴더는 읽기 전용)')
  process.exit(2)
}
const only = args.has('only') ? new RegExp(args.get('only')!) : null
const SEEDS = Array.from({ length: Number(args.get('seeds') ?? 5) }, (_, i) => i + 1)
const STEP = 100
const TICK = 200
const JOIN_WINDOW = 10_000
/** 잠정 합격 기준(F4-A 설계 §11) */
const CRITERIA = { errP95Mm: 50, errP99Mm: 200, stateMismatchPct: 0.1, wrongBranch: 0, waitReleaseFail: 0, waitStartMissed: 0, falseOffline: 0, resyncs: 0, truthP95IncreaseMm: 50 }

const index: RailMapIndex = indexRailMap(parseRailMap(mapArg.startsWith('http') ? await (await fetch(mapArg)).json() : JSON.parse(readFileSync(mapArg, 'utf8'))))
const linkLength = (a: number, b: number) => index.linkByEnds.get(linkKey(a, b))?.length ?? null
const isBranch = (n: number) => (index.linksFrom.get(n)?.length ?? 0) >= 2

// ---------------------------------------------------------------- 로그 읽기(모든 log_type)
const VEH = /^[A-Za-z]+-\d+$/
function logTypeOf(file: string): string {
  const parent = path.basename(path.dirname(file))
  const base = path.basename(file, '.jsonl')
  return /^[A-Z][A-Z0-9_]*_\d{8}_\d{2}$/.test(base) ? base.split('_')[0] : parent
}
function filesOfVehicle(dir: string): string[] {
  const out: string[] = []
  const st = [dir]
  while (st.length) {
    const d = st.pop()!
    for (const e of readdirSync(d)) {
      const p = path.join(d, e)
      const s = lstatSync(p)
      if (s.isSymbolicLink()) continue
      if (s.isDirectory()) st.push(p)
      else if (e.endsWith('.jsonl')) out.push(p)
    }
  }
  return out.map((f) => f.replaceAll('\\', '/')).sort()
}

const tRead = performance.now()
const inputs: VehicleInput[] = []
const readStats = { lines: 0, invalid: 0, converted: 0, droppedByConversion: 0, baselineEquivalenceChecked: 0 }
let t0 = Infinity
let posEnd = -Infinity
let lastT = -Infinity
for (const v of readdirSync(runDir).filter((e) => VEH.test(e)).sort()) {
  const files = filesOfVehicle(path.join(runDir, v))
  const lines: (InputLine & { f: number; n: number; t: number })[] = []
  files.forEach((f, fi) => {
    const lt = logTypeOf(f)
    const src = path.relative(runDir, f)
    let n = 0
    for (const raw of readFileSync(f, 'utf8').split('\n')) {
      if (!raw) continue
      n++
      readStats.lines++
      let o: { time?: unknown; grp?: unknown; ev?: unknown; data?: unknown }
      try {
        o = JSON.parse(raw)
      } catch {
        readStats.invalid++
        continue
      }
      const t = typeof o.time === 'string' ? Date.parse(o.time) : NaN
      if (!Number.isFinite(t) || typeof o.grp !== 'string' || typeof o.ev !== 'string') {
        readStats.invalid++
        continue
      }
      lines.push({ device_id: v, source: src, offset: n, log_type: lt, event_time: new Date(t).toISOString(), event_group: o.grp, event_name: o.ev, data: (o.data ?? null) as Record<string, unknown> | null, f: fi, n, t })
    }
  })
  lines.sort((a, b) => a.t - b.t || a.f - b.f || a.n - b.n)
  const res = toWireEvents(lines, { d3: false })
  const events: LiveWireEvent[] = []
  const file: number[] = []
  const line: number[] = []
  res.forEach((r, i) => {
    if ('sent' in r) {
      events.push(r.sent)
      file.push(lines[i].f)
      line.push(lines[i].n)
    } else readStats.droppedByConversion++
  })
  // 축소 끈 서버 = F1 변환 기준선(toWireEvents d3 켬)인지 — 앞 50대
  if (inputs.length < 50) {
    const base = toWireEvents(lines).flatMap((r) => ('sent' in r ? [r.sent] : []))
    const red = new VehicleReducer(NO_REDUCTION, linkLength)
    const ours = events.flatMap((e) => {
      const r = red.offer(e)
      return r.action === 'send' ? [r.event] : []
    })
    if (JSON.stringify(ours) !== JSON.stringify(base)) throw new Error(`기준선 변환 불일치: 차량 순번 ${inputs.length}`)
    readStats.baselineEquivalenceChecked++
  }
  readStats.converted += events.length
  if (events.length) {
    t0 = Math.min(t0, events[0].eventTime)
    lastT = Math.max(lastT, events[events.length - 1].eventTime)
    for (let i = events.length - 1; i >= 0; i--)
      if (events[i].kind !== 'heard') {
        posEnd = Math.max(posEnd, events[i].eventTime)
        break
      }
  }
  inputs.push({ deviceId: v, events, file: Int32Array.from(file), line: Int32Array.from(line) })
}
const V = inputs.length
const vIndex = new Map(inputs.map((v, i) => [v.deviceId, i]))
const T_S = Math.ceil((t0 + 10_000) / TICK) * TICK
const W_MAIN: [number, number] = [T_S + 5000, posEnd]
const END = Math.ceil((lastT + 15_000) / STEP) * STEP
const JOINS = [60_000, 120_000].map((d) => Math.ceil((t0 + d) / TICK) * TICK).filter((t) => t + JOIN_WINDOW < posEnd)
const S = (END - T_S) / STEP + 1
const sMainA = (W_MAIN[0] - T_S) / STEP
const sMainB = Math.floor((W_MAIN[1] - T_S) / STEP)
const setup = {
  vehicles: V,
  ...readStats,
  readMs: Math.round(performance.now() - tRead),
  spanS: (lastT - t0) / 1000,
  snapshotAtS: (T_S - t0) / 1000,
  mainWindowS: [(W_MAIN[0] - t0) / 1000, (W_MAIN[1] - t0) / 1000],
  endS: (END - t0) / 1000,
  joinsS: JOINS.map((j) => (j - t0) / 1000),
  samplesPerVehicle: S,
}
console.error(JSON.stringify({ setup }))

// ---------------------------------------------------------------- 참값(선택, check-live-accuracy.ts와 같은 해석)
const STATE_CODE: Record<string, number> = { moving: 1, stopped: 2, waiting: 3, offline: 4, unknown: 5 }
const STOP_CODE: Record<string, number> = { 'wait-node': 1, ambiguous: 2, 'dead-end': 3, 'max-links': 4 }
let truth: { x: Float64Array; y: Float64Array; link: Int32Array; node: Int32Array; off: Float64Array; len: Float64Array; moving: Uint8Array; ok: Uint8Array } | null = null
if (args.has('truth')) {
  const rows = new Map<string, number[][]>()
  const txt = readFileSync(args.get('truth')!, 'utf8').split('\n')
  for (let i = 1; i < txt.length; i++) {
    if (!txt[i]) continue
    const c = txt[i].split(',')
    let r = rows.get(c[1])
    if (!r) rows.set(c[1], (r = []))
    r.push([Number(c[0]) * 1000, +c[2], +c[3], +c[4], +c[5], +c[6]])
  }
  const N = V * S
  truth = { x: new Float64Array(N), y: new Float64Array(N), link: new Int32Array(N), node: new Int32Array(N), off: new Float64Array(N), len: new Float64Array(N), moving: new Uint8Array(N), ok: new Uint8Array(N) }
  for (const [dev, r] of rows) {
    const vi = vIndex.get(dev)
    if (vi === undefined) continue
    r.sort((a, b) => a[0] - b[0])
    let k = -1
    for (let s = 0; s < S; s++) {
      const t = T_S + s * STEP
      while (k + 1 < r.length && r[k + 1][0] <= t) k++
      if (k < 0) continue
      const [, drv, a, b, off, vel] = r[k]
      const i = vi * S + s
      if (drv) {
        const l = index.linkByEnds.get(linkKey(a, b))
        if (!l) continue
        const p = pointOnLink(index, l.id, off)!
        truth.x[i] = p.x
        truth.y[i] = p.y
        truth.link[i] = l.id
        truth.off[i] = off
        truth.len[i] = l.length
        truth.moving[i] = vel > 0 ? 1 : 0
      } else {
        const n = index.nodeById.get(a)
        if (!n) continue
        truth.x[i] = n.x
        truth.y[i] = n.y
        truth.node[i] = a
      }
      truth.ok[i] = 1
    }
  }
}
function truthPlaceMatches(place: number, i: number): boolean {
  const tr = truth!
  if (place > 0) return tr.link[i] === place
  const node = -place
  if (tr.node[i]) return tr.node[i] === node
  const l = index.linkById.get(tr.link[i])!
  return (l.from === node && tr.off[i] <= 50) || (l.to === node && tr.len[i] - tr.off[i] <= 50)
}

// ---------------------------------------------------------------- 표본
interface Samples {
  x: Float64Array
  y: Float64Array
  /** 링크 id(양수) 또는 −노드 id, 0 = 위치 없음 */
  place: Int32Array
  state: Uint8Array
  stop: Uint8Array
  limited: Uint8Array
  lastHeard: Float64Array
  vel: Float32Array
}
const newSamples = (): Samples => ({ x: new Float64Array(V * S), y: new Float64Array(V * S), place: new Int32Array(V * S), state: new Uint8Array(V * S), stop: new Uint8Array(V * S), limited: new Uint8Array(V * S), lastHeard: new Float64Array(V * S), vel: new Float32Array(V * S) })
const placeCode = (p: MapPlace) => ('link' in p ? p.link : -p.node)

interface RunDef {
  name: string
  group: string
  policy: ReductionPolicy
  delay: DelayModel
  /** 끊김 주입(차량 5% · 15초) — 비교 기준선도 같은 주입 */
  inject?: boolean
  /** 비교 기준선도 같은 지연(축소 없음)으로 — 지연 아래에서 축소 정책만의 영향을 본다 */
  sameDelayRef?: boolean
}

function injectOutages(src: VehicleInput[]): { inputs: VehicleInput[]; outages: { vi: number; from: number; to: number }[] } {
  const u = rng(20261102)
  const pick = new Set<number>()
  while (pick.size < Math.max(1, Math.round(V * 0.05))) pick.add(Math.floor(u() * V))
  const outages: { vi: number; from: number; to: number }[] = []
  const out = src.map((v, vi) => {
    if (!pick.has(vi)) return v
    const from = Math.round(T_S + 20_000 + u() * (posEnd - 30_000 - (T_S + 20_000)))
    const to = from + 15_000
    outages.push({ vi, from, to })
    const keep = v.events.map((e) => e.eventTime < from || e.eventTime >= to)
    return { deviceId: v.deviceId, events: v.events.filter((_, i) => keep[i]), file: v.file.filter((_, i) => keep[i]), line: v.line.filter((_, i) => keep[i]) }
  })
  return { inputs: out, outages }
}
const injected = injectOutages(inputs)

interface RunOut {
  samples: Samples
  digest: string
  feed: LiveFeed['stats']
  tracker: LiveFeed['tracker']['stats']
  server: ReplayServer['stats']
  bytes: ReplayServer['bytes']
  windowed: ReplayServer['windowed']
  feedLiveSteps: number
  steps: number
  latencyMs: number[]
  ageMs: number[]
  join: { samples: number; errs: number[]; placeMismatch: number; stateMismatch: number; wrongBranch: number }
  ms: number
}

async function execute(def: RunDef): Promise<RunOut> {
  const a = performance.now()
  const src = def.inject ? injected.inputs : inputs
  const server = new ReplayServer(src, { policy: def.policy, delay: def.delay, linkLength, countUntil: posEnd })
  const samples = newSamples()
  const latencyMs: number[] = []
  /** 정보 나이: 주 구간 표본마다 (조회 시각 − 위치 기준 관측 시각) — 보내지 않은 status까지 반영되는 실제 지연 */
  const ageMs: number[] = []
  const join = { samples: 0, errs: [] as number[], placeMismatch: 0, stateMismatch: 0, wrongBranch: 0 }
  let feedLiveSteps = 0
  let steps = 0
  const h = createHash('sha256')
  let mainFeed: LiveFeed | null = null
  const r = await driveReplay({
    server,
    makeFeed: (transport, clock) => {
      const feed = new LiveFeed(index, transport, { clock })
      if (!mainFeed) {
        // 갱신 지연: 본 수신 모듈이 live일 때 계산기가 받아들인 위치 관측의 (받은 시각 − 발생 시각). 묶음 200ms + 수집 지연
        mainFeed = feed
        const tr = feed.tracker
        const ingest = tr.ingest.bind(tr)
        tr.ingest = (e) => {
          const res = ingest(e)
          if (res === 'accepted' && feed.isLive && (e.k === 'status' || e.k === 'through' || e.k === 'arrival' || e.k === 'at-node')) latencyMs.push(clock.now() - e.t)
          return res
        }
      }
      return feed
    },
    start: T_S,
    end: END,
    stepMs: STEP,
    joins: JOINS,
    onStep(t, main, joins) {
      steps++
      if (main.isLive) feedLiveSteps++
      const s = (t - T_S) / STEP
      const byV = new Map<string, LivePosition>()
      for (const p of main.positionsAt(t)) {
        byV.set(p.vehicleId, p)
        const vi = vIndex.get(p.vehicleId)!
        const i = vi * S + s
        const pt = resolvePlace(index, p.place)
        if (!pt) continue
        samples.x[i] = pt.x
        samples.y[i] = pt.y
        samples.place[i] = placeCode(p.place)
        samples.state[i] = STATE_CODE[p.state]
        samples.stop[i] = p.stopReason ? STOP_CODE[p.stopReason] : 0
        samples.limited[i] = p.predictionLimited ? 1 : 0
        samples.lastHeard[i] = p.lastHeardAt ?? NaN
        samples.vel[i] = p.velocity ?? 0
        if (s >= sMainA && s <= sMainB) ageMs.push(t - p.observedAt)
        h.update(`${p.vehicleId}|${t}|${samples.place[i]}|${samples.state[i]}|${samples.stop[i]}\n`)
      }
      for (const j of joins) {
        if (t < j.at) continue
        if (t > j.at + JOIN_WINDOW) {
          if (j.feed.state !== 'stopped') j.feed.stop()
          continue
        }
        for (const q of j.feed.positionsAt(t)) {
          const p = byV.get(q.vehicleId)
          if (!p) continue
          const pa = resolvePlace(index, p.place)
          const pb = resolvePlace(index, q.place)
          if (!pa || !pb) continue
          join.samples++
          join.errs.push(Math.hypot(pa.x - pb.x, pa.y - pb.y))
          const ca = placeCode(p.place)
          const cb = placeCode(q.place)
          if (ca !== cb) join.placeMismatch++
          if (p.state !== q.state) join.stateMismatch++
          if (ca > 0 && cb > 0 && ca !== cb && index.linkById.get(ca)!.from === index.linkById.get(cb)!.from) join.wrongBranch++
        }
      }
    },
  })
  if (server.pending) throw new Error(`${def.name}: 보내지 않은 Delta ${server.pending}`)
  return { samples, digest: h.digest('hex').slice(0, 16), feed: r.main.stats, tracker: r.main.tracker.stats, server: server.stats, bytes: server.bytes, windowed: server.windowed, feedLiveSteps, steps, latencyMs, ageMs, join, ms: Math.round(performance.now() - a) }
}

// ---------------------------------------------------------------- 지표
const quant = (xs: ArrayLike<number>, ps = [0.5, 0.95, 0.99, 1]) => {
  const a = Float64Array.from(xs).sort()
  const r1 = (x: number) => Math.round(x * 10) / 10
  const out: Record<string, number | null> = { n: a.length }
  for (const p of ps) out[p === 1 ? 'max' : `p${Math.round(p * 100)}`] = a.length ? r1(a[Math.min(a.length - 1, Math.floor(p * (a.length - 1)))]) : null
  return out
}
const pct = (n: number, d: number) => (d ? Math.round((n / d) * 1e5) / 1e3 : 0)
const STATES = ['none', 'moving', 'stopped', 'waiting', 'offline', 'unknown']

function compare(run: RunOut, base: RunOut) {
  const A = run.samples
  const B = base.samples
  const errs: number[] = []
  const perVehicleP95: number[] = []
  let both = 0
  let onlyBase = 0
  let onlyRun = 0
  let placeMismatch = 0
  let stateMismatch = 0
  let over1m = 0
  let wrongBranch = 0
  let ambiguousExtra = 0
  let falseOffline = 0
  let earlyOffline = 0
  let lateOffline = 0
  let runMoving = 0
  let runLimited = 0
  let baseMoving = 0
  let baseLimited = 0
  const confusion: Record<string, number> = {}
  const heardLagMs: number[] = []
  const velDiff: number[] = []
  // 상태 변화 · 대기 구간 · 무수신 구간(차량별 시간축)
  let transBase = 0
  let transMatched = 0
  let transExtra = 0
  const transLagMs: number[] = []
  let waitEpisodes = 0
  let waitReleaseFail = 0
  let waitStartMissed = 0
  const offlineOnsetDelayMs: number[] = []
  let offlineOnsetUnmatched = 0
  let truthErrs: number[] | null = truth ? [] : null
  let truthPlaceOk = 0
  let truthStateOk = 0
  let truthN = 0
  let diffPolicyCaused = 0
  let diffBaselineWrong = 0
  for (let v = 0; v < V; v++) {
    const ve: number[] = []
    const o = v * S
    for (let s = sMainA; s <= sMainB; s++) {
      const i = o + s
      if (!A.state[i] || !B.state[i]) {
        if (B.state[i]) onlyBase++
        else if (A.state[i]) onlyRun++
        continue
      }
      both++
      const e = Math.hypot(A.x[i] - B.x[i], A.y[i] - B.y[i])
      errs.push(e)
      ve.push(e)
      if (e > 1000) over1m++
      const pm = A.place[i] !== B.place[i]
      if (pm) placeMismatch++
      if (A.state[i] !== B.state[i]) {
        stateMismatch++
        const k = `${STATES[B.state[i]]}→${STATES[A.state[i]]}`
        confusion[k] = (confusion[k] ?? 0) + 1
      }
      if (A.place[i] > 0 && B.place[i] > 0 && pm) {
        const fa = index.linkById.get(A.place[i])!.from
        if (fa === index.linkById.get(B.place[i])!.from && isBranch(fa)) wrongBranch++
      }
      if (A.stop[i] === 2 && B.state[i] === 1 && B.stop[i] !== 2) ambiguousExtra++
      if (A.state[i] === 4 && B.state[i] !== 4) {
        // 기준선도 2초 안에 무수신이 되면 '일찍 판정'(heard 합치기로 마지막 수신 시각이 최대 2초 이르다), 아니면 오판
        let soon = false
        for (let k = 1; k <= 20 && s + k < S; k++) if (B.state[i + k] === 4) soon = true
        if (soon) earlyOffline++
        else falseOffline++
      }
      if (B.state[i] === 4 && A.state[i] !== 4) lateOffline++
      if (A.state[i] === 1) {
        runMoving++
        if (A.limited[i]) runLimited++
      }
      if (B.state[i] === 1) {
        baseMoving++
        if (B.limited[i]) baseLimited++
      }
      const lag = B.lastHeard[i] - A.lastHeard[i]
      if (Number.isFinite(lag)) heardLagMs.push(lag)
      velDiff.push(Math.abs(A.vel[i] - B.vel[i]))
      if (truth && truth.ok[i]) {
        truthN++
        const te = Math.hypot(A.x[i] - truth.x[i], A.y[i] - truth.y[i])
        truthErrs!.push(te)
        if (truthPlaceMatches(A.place[i], i)) truthPlaceOk++
        if (truth.moving[i] ? A.state[i] === 1 : A.state[i] === 2 || A.state[i] === 3) truthStateOk++
        if (pm) {
          if (truthPlaceMatches(B.place[i], i)) diffPolicyCaused++
          else diffBaselineWrong++
        }
      }
    }
    if (ve.length) perVehicleP95.push(quant(ve, [0.95]).p95!)
    // 상태 변화(주 구간): 기준선 변화마다 ±500ms 안에 같은 변화가 정책에 있는가
    const trans = (X: Samples) => {
      const out: { s: number; k: number; used: boolean }[] = []
      for (let s = sMainA + 1; s <= sMainB; s++) {
        const p = X.state[o + s - 1]
        const c = X.state[o + s]
        if (p && c && p !== c) out.push({ s, k: p * 8 + c, used: false })
      }
      return out
    }
    const tb = trans(B)
    const ta = trans(A)
    let j0 = 0
    for (const b of tb) {
      transBase++
      while (j0 < ta.length && ta[j0].s < b.s - 5) j0++
      for (let j = j0; j < ta.length && ta[j].s <= b.s + 5; j++) {
        if (!ta[j].used && ta[j].k === b.k) {
          ta[j].used = true
          transMatched++
          transLagMs.push((ta[j].s - b.s) * STEP)
          break
        }
      }
    }
    transExtra += ta.filter((x) => !x.used).length
    // 대기 구간(주 구간에서 끝난 것): 해제 실패 = 기준선이 끝난 뒤 1초 내내 정책은 대기, 기준선은 0.5초 내내 대기 아님
    for (let s = sMainA; s <= sMainB; s++) {
      if (B.state[o + s] !== 3 || (s > sMainA && B.state[o + s - 1] === 3)) continue
      let e = s
      while (e <= sMainB && B.state[o + e] === 3) e++
      if (e > sMainB) break
      waitEpisodes++
      let overlap = false
      for (let k = s; k < e; k++) if (A.state[o + k] === 3) overlap = true
      if (!overlap && e - s >= 3) waitStartMissed++
      let stuck = e + 10 <= S - 1
      for (let k = e; stuck && k <= e + 10; k++) if (A.state[o + k] !== 3) stuck = false
      let baseFree = true
      for (let k = e; k <= e + 5 && k < S; k++) if (B.state[o + k] === 3) baseFree = false
      if (stuck && baseFree) waitReleaseFail++
      s = e
    }
    // 무수신 시작(전 구간): 기준선 시작마다 정책의 가장 가까운 시작(±15초)
    const onsets = (X: Samples) => {
      const out: number[] = []
      for (let s = 1; s < S; s++) if (X.state[o + s] === 4 && X.state[o + s - 1] !== 4) out.push(s)
      return out
    }
    const ob = onsets(B)
    const oa = onsets(A)
    for (const b of ob) {
      let best: number | null = null
      for (const a of oa) if (Math.abs(a - b) <= 150 && (best === null || Math.abs(a - b) < Math.abs(best - b))) best = a
      if (best === null) offlineOnsetUnmatched++
      else offlineOnsetDelayMs.push((best - b) * STEP)
    }
  }
  const e = quant(errs)
  const res: Record<string, unknown> = {
    samples: both,
    positionOnlyInBase: onlyBase,
    positionOnlyInRun: onlyRun,
    error: e,
    over1mPct: pct(over1m, both),
    perVehicleP95: quant(perVehicleP95, [0, 0.5, 1]),
    placeMismatchPct: pct(placeMismatch, both),
    stateMismatch,
    stateMismatchPct: pct(stateMismatch, both),
    confusion,
    transitions: { base: transBase, matched: transMatched, missing: transBase - transMatched, extra: transExtra, lagMs: quant(transLagMs, [0.5, 0.95, 1]) },
    wrongBranch,
    ambiguousExtra,
    wait: { episodes: waitEpisodes, releaseFail: waitReleaseFail, startMissed: waitStartMissed },
    falseOffline,
    earlyOfflineSamples: earlyOffline,
    lateOfflineSamples: lateOffline,
    offlineOnset: { matched: offlineOnsetDelayMs.length, unmatched: offlineOnsetUnmatched, delayMs: quant(offlineOnsetDelayMs, [0, 0.5, 1]) },
    lastHeardLagMs: quant(heardLagMs, [0.5, 0.99, 1]),
    velDiffMmS: quant(velDiff, [0.95, 0.99, 1]),
    predictionLimitedPct: { run: pct(runLimited, runMoving), base: pct(baseLimited, baseMoving) },
  }
  if (truthErrs) {
    res.truth = { n: truthN, error: quant(truthErrs), linkAccuracyPct: pct(truthPlaceOk, truthN), stateAccuracyPct: pct(truthStateOk, truthN), placeDiffPolicyCaused: diffPolicyCaused, placeDiffBaselineWrong: diffBaselineWrong }
  }
  return res
}

function efficiency(run: RunOut, base: RunOut) {
  const cut = (a: number, b: number) => (b ? Math.round((1 - a / b) * 1e4) / 100 : 0)
  // 감소율 · 초당 값은 위치 구간(t0 ~ 마지막 위치 이벤트)에 보낸 것만으로 — 실행 끝 꼬리 구간(대부분 heard)을 빼야 과대 계산이 없다
  const W = run.windowed
  const BW = base.windowed
  const byKind: Record<string, { sent: number; cutPct: number }> = {}
  for (const k of Object.keys(BW.byKind)) byKind[k] = { sent: W.byKind[k] ?? 0, cutPct: cut(W.byKind[k] ?? 0, BW.byKind[k]) }
  const span = (posEnd - t0) / 1000
  return {
    window: '위치 구간(t0 ~ 마지막 위치 이벤트)',
    events: W.events,
    eventCutPct: cut(W.events, BW.events),
    byKind,
    frameBytes: W.frameBytes,
    frameByteCutPct: cut(W.frameBytes, BW.frameBytes),
    perVehicleSec: { events: Math.round((W.events / V / span) * 10) / 10, bytes: Math.round(W.frameBytes / V / span) },
    fiveThousandMBpsLinear: Math.round(((W.frameBytes / V / span) * 5000) / 1e5) / 10,
    wholeRun: { events: run.server.sentEvents, eventCutPct: cut(run.server.sentEvents, base.server.sentEvents), frameBytes: run.bytes.deltaFrames + run.bytes.heartbeatFrames, frameByteCutPct: cut(run.bytes.deltaFrames + run.bytes.heartbeatFrames, base.bytes.deltaFrames + base.bytes.heartbeatFrames), eventJsonByteCutPct: cut(run.bytes.eventJson, base.bytes.eventJson) },
    livenessHeard: run.server.livenessHeard,
    suppressedByKind: run.server.suppressedByKind,
  }
}

function stability(run: RunOut) {
  return {
    resyncs: run.feed.resyncs,
    resyncReasons: run.feed.resyncReasons,
    reorderedEvents: run.feed.reorderedEvents,
    duplicateEvents: run.feed.duplicateEvents,
    feedLivePct: pct(run.feedLiveSteps, run.steps),
    tracker: { late: run.tracker.late, stale: run.tracker.stale, duplicate: run.tracker.duplicate, ignored: run.tracker.ignored, unknown: run.tracker.unknown },
    d3Dropped: run.server.d3Dropped,
    arrivalInversions: run.server.arrivalInversions,
    updateLatencyMs: quant(run.latencyMs, [0.5, 0.95, 0.99, 1]),
    observationAgeMs: quant(run.ageMs, [0.5, 0.95, 0.99, 1]),
    join: { samples: run.join.samples, error: quant(run.join.errs, [0.95, 1]), placeMismatchPct: pct(run.join.placeMismatch, run.join.samples), stateMismatchPct: pct(run.join.stateMismatch, run.join.samples), wrongBranch: run.join.wrongBranch },
  }
}

function verdict(acc: Record<string, unknown>, stab: { resyncs: number }, baseAcc: Record<string, unknown> | null) {
  const e = acc.error as Record<string, number>
  const fails: string[] = []
  if (e.p95 > CRITERIA.errP95Mm) fails.push(`오차 p95 ${e.p95}mm > ${CRITERIA.errP95Mm}`)
  if (e.p99 > CRITERIA.errP99Mm) fails.push(`오차 p99 ${e.p99}mm > ${CRITERIA.errP99Mm}`)
  if ((acc.stateMismatchPct as number) > CRITERIA.stateMismatchPct) fails.push(`상태 불일치 ${acc.stateMismatchPct}% > ${CRITERIA.stateMismatchPct}%`)
  if ((acc.wrongBranch as number) > CRITERIA.wrongBranch) fails.push(`다른 갈래 ${acc.wrongBranch}`)
  if ((acc.wait as { releaseFail: number }).releaseFail > CRITERIA.waitReleaseFail) fails.push(`대기 해제 실패 ${(acc.wait as { releaseFail: number }).releaseFail}`)
  if ((acc.wait as { startMissed: number }).startMissed > CRITERIA.waitStartMissed) fails.push(`대기 시작 누락 ${(acc.wait as { startMissed: number }).startMissed}`)
  if ((acc.falseOffline as number) > CRITERIA.falseOffline) fails.push(`무수신 오판 ${acc.falseOffline}`)
  if (stab.resyncs > CRITERIA.resyncs) fails.push(`재동기화 ${stab.resyncs}`)
  if (acc.truth && baseAcc?.truth) {
    const inc = ((acc.truth as { error: { p95: number } }).error.p95 ?? 0) - ((baseAcc.truth as { error: { p95: number } }).error.p95 ?? 0)
    if (inc > CRITERIA.truthP95IncreaseMm) fails.push(`참값 오차 p95 +${Math.round(inc)}mm > ${CRITERIA.truthP95IncreaseMm}`)
  }
  return { pass: fails.length === 0, fails }
}

// ---------------------------------------------------------------- 실행 목록
const P = (p: Partial<ReductionPolicy>): ReductionPolicy => ({ ...NO_REDUCTION, ...p })
const COMBO: ReductionPolicy = { wait: { kind: 'first' }, status: { kind: 'change', keepaliveMs: 1000 }, heard: { kind: 'aggregate', ms: 2000 }, go: { kind: 'window', windowMs: 1000 }, livenessMs: 2000 }
const none: DelayModel = { kind: 'none' }
const RUNS: RunDef[] = [
  { name: 'F4-1/W1', group: 'F4-1', policy: P({ wait: { kind: 'first' } }), delay: none },
  { name: 'F4-1/W2', group: 'F4-1', policy: P({ wait: { kind: 'every', everyMs: 1000 } }), delay: none },
  { name: 'F4-2/S1', group: 'F4-2', policy: P({ status: { kind: 'change', keepaliveMs: 2000 } }), delay: none },
  { name: 'F4-2/S2', group: 'F4-2', policy: P({ status: { kind: 'change', keepaliveMs: 1000 } }), delay: none },
  { name: 'F4-2/S3', group: 'F4-2', policy: P({ status: { kind: 'min-interval', ms: 500 } }), delay: none },
  { name: 'F4-2/S4', group: 'F4-2', policy: P({ status: { kind: 'min-interval', ms: 1000 } }), delay: none },
  { name: 'F4-3/H1', group: 'F4-3', policy: P({ heard: { kind: 'aggregate', ms: 2000 } }), delay: none },
  { name: 'F4-3/H1+끊김주입', group: 'F4-3', policy: P({ heard: { kind: 'aggregate', ms: 2000 } }), delay: none, inject: true },
  { name: 'F4-4/G1', group: 'F4-4', policy: P({ go: { kind: 'window', windowMs: 1000 } }), delay: none },
  { name: 'F4-4/G2', group: 'F4-4', policy: P({ go: { kind: 'until-departed' } }), delay: none },
  ...[50, 100, 200, 500].map((ms): RunDef => ({ name: `F4-5/DF${ms}`, group: 'F4-5', policy: NO_REDUCTION, delay: { kind: 'fixed', ms } })),
  ...[50, 100, 200, 500].flatMap((ms) => SEEDS.map((seed): RunDef => ({ name: `F4-5/DV1-${ms}#${seed}`, group: 'F4-5', policy: NO_REDUCTION, delay: { kind: 'per-event', meanMs: ms, seed } }))),
  // DV2-500 = 묶음 1,000ms = 수집 에이전트 설정 Flush 1(agent/fluent-bit/fluent-bit.conf)
  ...[50, 100, 200, 500].flatMap((ms) => SEEDS.map((seed): RunDef => ({ name: `F4-5/DV2-${ms}#${seed}`, group: 'F4-5', policy: NO_REDUCTION, delay: { kind: 'flush', periodMs: 2 * ms, seed } }))),
  { name: 'F4-6/조합', group: 'F4-6', policy: COMBO, delay: none },
  { name: 'F4-6/조합+DF200', group: 'F4-6', policy: COMBO, delay: { kind: 'fixed', ms: 200 }, sameDelayRef: true },
  { name: 'F4-6/조합+DF500', group: 'F4-6', policy: COMBO, delay: { kind: 'fixed', ms: 500 }, sameDelayRef: true },
  ...SEEDS.map((seed): RunDef => ({ name: `F4-6/조합+DV2-1000#${seed}`, group: 'F4-6', policy: COMBO, delay: { kind: 'flush', periodMs: 1000, seed }, sameDelayRef: true })),
]

// ---------------------------------------------------------------- 실행
writeFileSync(outFile, '')
const emit = (o: unknown) => appendFileSync(outFile, JSON.stringify(o) + '\n')
emit({ type: 'setup', setup, criteria: CRITERIA, injectedOutages: injected.outages.length, truth: !!truth })

const base = await execute({ name: '기준선', group: 'B0', policy: NO_REDUCTION, delay: none })
const base2 = await execute({ name: '기준선(재실행)', group: 'B0', policy: NO_REDUCTION, delay: none })
if (base.digest !== base2.digest) throw new Error(`기준선 재생이 결정적이지 않음: ${base.digest} ≠ ${base2.digest}`)
const baseSelf = compare(base, base)
const baseRecord = {
  type: 'run',
  name: '기준선',
  group: 'B0',
  policy: describePolicy(NO_REDUCTION),
  delay: 'D0',
  digest: base.digest,
  deterministic: true,
  ms: base.ms,
  baselineIntrinsic: {
    // 기준선 자체(원본 · 계산기 고유) — 축소 정책 오류와 따로 본다
    states: Object.fromEntries(STATES.slice(1).map((s, k) => [s, count(base.samples.state, k + 1, true)])),
    ambiguousSamples: count(base.samples.stop, 2, true),
    maxLinksSamples: count(base.samples.stop, 4, true),
    predictionLimitedPct: baseSelf.predictionLimitedPct,
    truth: baseSelf.truth,
  },
  efficiency: efficiency(base, base),
  stability: stability(base),
}
emit(baseRecord)
console.error(JSON.stringify({ run: '기준선', ms: base.ms, digest: base.digest }))
function count(a: Uint8Array, code: number, mainOnly: boolean) {
  let n = 0
  for (let v = 0; v < V; v++) for (let s = mainOnly ? sMainA : 0; s <= (mainOnly ? sMainB : S - 1); s++) if (a[v * S + s] === code) n++
  return n
}

let injBase: RunOut | null = null
for (const def of RUNS) {
  if (only && !only.test(def.name)) continue
  let ref = base
  if (def.inject) {
    injBase ??= await execute({ name: '기준선+끊김주입', group: 'B0', policy: NO_REDUCTION, delay: none, inject: true })
    ref = injBase
  } else if (def.sameDelayRef && def.delay.kind !== 'none') {
    ref = await execute({ name: `기준선+${describeDelay(def.delay)}`, group: 'B0', policy: NO_REDUCTION, delay: def.delay })
  }
  const run = await execute(def)
  const acc = compare(run, ref)
  const stab = stability(run)
  const rec = {
    type: 'run',
    name: def.name,
    group: def.group,
    policy: describePolicy(def.policy),
    delay: describeDelay(def.delay),
    inject: !!def.inject,
    ms: run.ms,
    accuracy: acc,
    efficiency: efficiency(run, ref),
    stability: stab,
    reference: def.inject ? '기준선+끊김주입' : def.sameDelayRef && def.delay.kind !== 'none' ? `기준선(축소 없음)+${describeDelay(def.delay)}` : '기준선(D0)',
    verdict: verdict(acc, stab, def.inject || def.sameDelayRef ? null : baseSelf),
  }
  emit(rec)
  console.error(JSON.stringify({ run: def.name, ms: run.ms, pass: rec.verdict.pass, fails: rec.verdict.fails, eventCut: rec.efficiency.eventCutPct }))
}
