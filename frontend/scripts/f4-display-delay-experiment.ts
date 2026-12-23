// DSH-514 실시간 위치 표시 지연 실험(로컬 전용: 실제 맵 · 시뮬레이터 로그가 data/ 아래 있을 때). 출력은 건수 · 비율 · mm · ms뿐(원문 · 번호 · 좌표 없음).
//   node --max-old-space-size=8192 scripts/f4-display-delay-experiment.ts --run=<실행 폴더> --map=<map.json> --out=<결과.jsonl> [--truth=<참값 csv>]
// 수집 지연 모델(replay.ts)로 서버 흉내 → LiveFeed(표시 지연 off / auto) → 100ms마다 위치. 비교 기준(같은 '보여 준 시각' τ = p.at):
//   ① 이상(지연 0): 모든 이벤트를 발생 시각대로 τ까지 넣은 계산기 — 계산기 자체의 한계는 같고 지연 영향만 남는다
//   ② (참값이 있으면) 시뮬레이터 참값
import { appendFileSync, lstatSync, readdirSync, readFileSync, writeFileSync } from 'node:fs'
import path from 'node:path'

import { LiveTracker, type LivePosition } from '../src/map/position/live.ts'
import { wireEventToPosition, type LiveWireEvent } from '../src/map/position/liveContract.ts'
import { LiveFeed } from '../src/map/position/liveFeed.ts'
import { resolvePlace } from '../src/map/position/model.ts'
import { indexRailMap, linkKey, pointOnLink, type RailMapIndex } from '../src/map/railMapIndex.ts'
import { parseRailMap } from '../src/map/validate.ts'
import { NO_REDUCTION, VehicleReducer } from './live-contract/reduce.ts'
import { describeDelay, driveReplay, ReplayServer, type DelayModel, type VehicleInput } from './live-contract/replay.ts'
import { toWireEvents, type InputLine } from './live-contract/toWire.ts'

const args = new Map(process.argv.slice(2).map((a) => [a.replace(/^--/, '').split('=')[0], a.includes('=') ? a.slice(a.indexOf('=') + 1) : 'true']))
const runDir = args.get('run')
const mapArg = args.get('map')
const outFile = args.get('out')
if (!runDir || !mapArg || !outFile) {
  console.error('usage: node scripts/f4-display-delay-experiment.ts --run=<dir> --map=<map.json|url> --out=<result.jsonl> [--truth=<csv>]')
  process.exit(2)
}
if (!path.relative(path.resolve(runDir), path.resolve(outFile)).startsWith('..')) {
  console.error('--out은 입력 실행 폴더 밖이어야 합니다(원본 로그 폴더는 읽기 전용)')
  process.exit(2)
}
const STEP = 100
const TICK = 200
const index: RailMapIndex = indexRailMap(parseRailMap(mapArg.startsWith('http') ? await (await fetch(mapArg)).json() : JSON.parse(readFileSync(mapArg, 'utf8'))))
const linkLength = (a: number, b: number) => index.linkByEnds.get(linkKey(a, b))?.length ?? null

// ---------------------------------------------------------------- 로그 읽기(f4-reduction-experiment.ts와 같은 순서 · 변환)
const VEH = /^[A-Za-z]+-\d+$/
const logTypeOf = (file: string) => (/^[A-Z][A-Z0-9_]*_\d{8}_\d{2}$/.test(path.basename(file, '.jsonl')) ? path.basename(file, '.jsonl').split('_')[0] : path.basename(path.dirname(file)))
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
const inputs: VehicleInput[] = []
let t0 = Infinity
let posEnd = -Infinity
for (const v of readdirSync(runDir).filter((e) => VEH.test(e)).sort()) {
  const lines: (InputLine & { f: number; n: number; t: number })[] = []
  filesOfVehicle(path.join(runDir, v)).forEach((f, fi) => {
    const lt = logTypeOf(f)
    const src = path.relative(runDir, f)
    let n = 0
    for (const raw of readFileSync(f, 'utf8').split('\n')) {
      if (!raw) continue
      n++
      let o: { time?: unknown; grp?: unknown; ev?: unknown; data?: unknown }
      try {
        o = JSON.parse(raw)
      } catch {
        continue
      }
      const t = typeof o.time === 'string' ? Date.parse(o.time) : NaN
      if (!Number.isFinite(t) || typeof o.grp !== 'string' || typeof o.ev !== 'string') continue
      lines.push({ device_id: v, source: src, offset: n, log_type: lt, event_time: new Date(t).toISOString(), event_group: o.grp, event_name: o.ev, data: (o.data ?? null) as Record<string, unknown> | null, f: fi, n, t })
    }
  })
  lines.sort((a, b) => a.t - b.t || a.f - b.f || a.n - b.n)
  const events: LiveWireEvent[] = []
  const file: number[] = []
  const line: number[] = []
  toWireEvents(lines, { d3: false }).forEach((r, i) => {
    if (!('sent' in r)) return
    events.push(r.sent)
    file.push(lines[i].f)
    line.push(lines[i].n)
  })
  if (events.length) {
    t0 = Math.min(t0, events[0].eventTime)
    for (let i = events.length - 1; i >= 0; i--)
      if (events[i].kind !== 'heard') {
        posEnd = Math.max(posEnd, events[i].eventTime)
        break
      }
  }
  inputs.push({ deviceId: v, events, file: Int32Array.from(file), line: Int32Array.from(line) })
}
const V = inputs.length
const T_S = Math.ceil((t0 + 10_000) / TICK) * TICK
const MAIN: [number, number] = [T_S + 15_000, posEnd] // 지연 추정 · 화면 시각이 자리 잡은 뒤
// 이상(지연 0) 기준 이벤트: 축소 없는 서버 출력(발생 시각순) — 차량별로 만든 뒤 시각순으로 합침
const ideal: ReturnType<typeof wireEventToPosition>[] = []
for (const v of inputs) {
  const red = new VehicleReducer(NO_REDUCTION, linkLength)
  for (const e of v.events) {
    const r = red.offer(e)
    if (r.action === 'send') ideal.push(wireEventToPosition(r.event))
  }
}
ideal.sort((a, b) => a.t - b.t)
console.error(JSON.stringify({ vehicles: V, events: ideal.length, mainS: [(MAIN[0] - t0) / 1000, (MAIN[1] - t0) / 1000] }))

// ---------------------------------------------------------------- 참값(선택): 차량별 (시각, 주행, a, b, 거리)
const truth = new Map<string, { t: Float64Array; drv: Uint8Array; a: Int32Array; b: Int32Array; off: Float64Array }>()
if (args.has('truth')) {
  const rows = new Map<string, number[][]>()
  const txt = readFileSync(args.get('truth')!, 'utf8').split('\n')
  for (let i = 1; i < txt.length; i++) {
    if (!txt[i]) continue
    const c = txt[i].split(',')
    let r = rows.get(c[1])
    if (!r) rows.set(c[1], (r = []))
    r.push([Number(c[0]) * 1000, +c[2], +c[3], +c[4], +c[5]])
  }
  for (const [dev, r] of rows) {
    r.sort((x, y) => x[0] - y[0])
    truth.set(dev, { t: Float64Array.from(r, (x) => x[0]), drv: Uint8Array.from(r, (x) => x[1]), a: Int32Array.from(r, (x) => x[2]), b: Int32Array.from(r, (x) => x[3]), off: Float64Array.from(r, (x) => x[4]) })
  }
}
function truthXY(dev: string, t: number): { x: number; y: number; link: number | null; node: number | null } | null {
  const T = truth.get(dev)
  if (!T) return null
  let lo = 0
  let hi = T.t.length - 1
  let k = -1
  while (lo <= hi) {
    const m = (lo + hi) >> 1
    if (T.t[m] <= t) {
      k = m
      lo = m + 1
    } else hi = m - 1
  }
  if (k < 0) return null
  if (T.drv[k]) {
    const l = index.linkByEnds.get(linkKey(T.a[k], T.b[k]))
    if (!l) return null
    const p = pointOnLink(index, l.id, T.off[k])!
    return { x: p.x, y: p.y, link: l.id, node: null }
  }
  const n = index.nodeById.get(T.a[k])
  return n ? { x: n.x, y: n.y, link: null, node: T.a[k] } : null
}

// ---------------------------------------------------------------- 실행
const quant = (xs: number[], ps = [0.5, 0.95, 0.99, 1]) => {
  const a = Float64Array.from(xs).sort()
  const out: Record<string, number | null> = { n: a.length }
  for (const p of ps) out[p === 1 ? 'max' : `p${Math.round(p * 100)}`] = a.length ? Math.round(a[Math.min(a.length - 1, Math.floor(p * (a.length - 1)))] * 10) / 10 : null
  return out
}
const pct = (n: number, d: number) => (d ? Math.round((n / d) * 1e5) / 1e3 : 0)
const placeKey = (p: LivePosition) => ('node' in p.place ? -p.place.node : p.place.link)

async function run(delay: DelayModel, display: 'off' | 'auto') {
  const a0 = performance.now()
  const server = new ReplayServer(inputs, { policy: NO_REDUCTION, delay, linkLength })
  const idealTracker = new LiveTracker(index)
  let ii = 0
  const errIdeal: number[] = []
  const errTruth: number[] = []
  const shown: number[] = []
  let samples = 0
  let placeMismatch = 0
  let truthLinkOk = 0
  let truthN = 0
  let moving = 0
  let limited = 0
  let ambiguous = 0
  let idealAmbiguous = 0
  let stateMismatch = 0
  let backwards = 0
  let lastShown = -Infinity
  let maxQueued = 0
  let feedRef: LiveFeed | null = null
  const r = await driveReplay({
    server,
    makeFeed: (transport, clock) => (feedRef = new LiveFeed(index, transport, { clock, display: { mode: display } })),
    start: T_S,
    end: Math.ceil(posEnd / STEP) * STEP,
    stepMs: STEP,
    onStep(t, main) {
      maxQueued = Math.max(maxQueued, main.delayedEvents)
      const ps = main.positionsAt(t)
      if (!ps.length) return
      const tau = ps[0].at
      if (tau < lastShown) backwards++
      lastShown = tau
      // 이상 계산기를 τ까지
      while (ii < ideal.length && ideal[ii].t <= tau) idealTracker.ingest(ideal[ii++])
      if (t < MAIN[0]) return
      shown.push(t - tau)
      const best = new Map(idealTracker.positionsAt(tau).map((p) => [p.vehicleId, p]))
      for (const p of ps) {
        const q = best.get(p.vehicleId)
        const a = resolvePlace(index, p.place)
        if (!q || !a) continue
        const b = resolvePlace(index, q.place)!
        samples++
        errIdeal.push(Math.hypot(a.x - b.x, a.y - b.y))
        if (placeKey(p) !== placeKey(q)) placeMismatch++
        if (p.state !== q.state) stateMismatch++
        if (p.state === 'moving') {
          moving++
          if (p.predictionLimited) limited++
          if (p.stopReason === 'ambiguous') ambiguous++
        }
        if (q.state === 'moving' && q.stopReason === 'ambiguous') idealAmbiguous++
        const tr = truth.size ? truthXY(p.vehicleId, tau) : null
        if (tr) {
          truthN++
          errTruth.push(Math.hypot(a.x - tr.x, a.y - tr.y))
          if ('link' in p.place ? tr.link === p.place.link : tr.node === p.place.node) truthLinkOk++
        }
      }
    },
  })
  void feedRef
  return {
    type: 'run',
    delay: describeDelay(delay),
    display,
    ms: Math.round(performance.now() - a0),
    samples,
    shownDelayMs: quant(shown, [0, 0.5, 0.95, 1]),
    vsIdeal: { error: quant(errIdeal), placeMismatchPct: pct(placeMismatch, samples), stateMismatchPct: pct(stateMismatch, samples) },
    truth: truthN ? { error: quant(errTruth), linkAccuracyPct: pct(truthLinkOk, truthN) } : null,
    predictionLimitedPct: pct(limited, moving),
    ambiguousStopPct: pct(ambiguous, moving),
    idealAmbiguousSamples: idealAmbiguous,
    backwards,
    maxQueuedEvents: maxQueued,
    resyncs: r.main.stats.resyncs,
    tracker: { late: r.main.tracker.stats.late, stale: r.main.tracker.stats.stale },
    queuedAtEnd: r.main.delayedEvents,
  }
}

writeFileSync(outFile, '')
const DELAYS: DelayModel[] = [
  { kind: 'none' },
  { kind: 'fixed', ms: 500 },
  { kind: 'flush', periodMs: 1000, seed: 1 },
  // 발생 → 수신 지연을 흉내 낸 값
  { kind: 'fixed', ms: 3000 },
]
for (const d of DELAYS)
  for (const display of ['off', 'auto'] as const) {
    const rec = await run(d, display)
    appendFileSync(outFile, JSON.stringify(rec) + '\n')
    console.error(JSON.stringify({ delay: rec.delay, display, ms: rec.ms, shown: rec.shownDelayMs, idealP95: rec.vsIdeal.error.p95, truthP95: rec.truth?.error.p95, limited: rec.predictionLimitedPct, ambiguous: rec.ambiguousStopPct }))
  }
