// DSH-514 로컬 검증(실제 맵 · 시뮬레이터 로그 · 참값, 저장소 밖 데이터): 실시간 위치 계산(position/live.ts)을 별도로 기록한 참값과 비교한다.
// 참값은 같은 실행에서 따로 기록한 차량 상태이고, 계산기 출력과 무관한 독립 정답이다.
// 이벤트는 시각 순으로 '그 시각까지 온 것만' 넣고 위치를 잰다(인과적). 출력은 건수 · 비율 · 오차(mm)뿐(좌표 · 번호 · 원문 없음).
//   node scripts/check-live-accuracy.ts <map.json> <data/ 아래 실행 폴더> <truth.csv> [--step=100] [--max-extrap=2000]
import { readFileSync } from 'node:fs'

import { readRun } from '../dev/simLogs.ts'
import { LiveTracker, type LivePosition } from '../src/map/position/live.ts'
import { resolvePlace, type MapPlace } from '../src/map/position/model.ts'
import type { PositionEvent } from '../src/map/position/normalize.ts'
import { indexRailMap, linkKey, pointOnLink } from '../src/map/railMapIndex.ts'
import { parseRailMap } from '../src/map/validate.ts'

const [mapFile, runDir, truthFile, ...opts] = process.argv.slice(2)
if (!mapFile || !runDir || !truthFile) {
  console.error('usage: node scripts/check-live-accuracy.ts <map.json> <run dir> <truth.csv> [--step=100] [--max-extrap=2000]')
  process.exit(2)
}
const opt = (name: string, d: number) => Number(opts.find((o) => o.startsWith(`--${name}=`))?.split('=')[1] ?? d)
const step = opt('step', 100)
const maxExtrapolationMs = opt('max-extrap', 2000)
const index = indexRailMap(parseRailMap(JSON.parse(readFileSync(mapFile, 'utf8'))))

// ---------------------------------------------------------------- 참값: 차량별 (시각 ms, 주행, 링크 양 끝, 링크 안 거리, 속도)
// 참값 시각은 시뮬레이션 epoch 초 — 로그 time(UTC ms)과 같은 시계라 ×1000만 한다
interface Truth {
  t: Float64Array
  drv: Uint8Array
  a: Int32Array
  b: Int32Array
  off: Float64Array
  v: Float64Array
  n: number
}
const truth = new Map<string, Truth>()
{
  const rows = new Map<string, number[][]>()
  const lines = readFileSync(truthFile, 'utf8').split('\n')
  for (let i = 1; i < lines.length; i++) {
    if (!lines[i]) continue
    const c = lines[i].split(',')
    let r = rows.get(c[1])
    if (!r) rows.set(c[1], (r = []))
    r.push([Number(c[0]) * 1000, +c[2], +c[3], +c[4], +c[5], +c[6]])
  }
  for (const [dev, r] of rows) {
    r.sort((x, y) => x[0] - y[0])
    const n = r.length
    const T: Truth = { t: new Float64Array(n), drv: new Uint8Array(n), a: new Int32Array(n), b: new Int32Array(n), off: new Float64Array(n), v: new Float64Array(n), n }
    r.forEach((x, i) => {
      T.t[i] = x[0]
      T.drv[i] = x[1]
      T.a[i] = x[2]
      T.b[i] = x[3]
      T.off[i] = x[4]
      T.v[i] = x[5]
    })
    truth.set(dev, T)
  }
}

function lastLE(arr: ArrayLike<number>, x: number): number {
  let lo = 0
  let hi = arr.length - 1
  let r = -1
  while (lo <= hi) {
    const m = (lo + hi) >> 1
    if (arr[m] <= x) {
      r = m
      lo = m + 1
    } else hi = m - 1
  }
  return r
}

interface TruthAt {
  x: number
  y: number
  moving: boolean
  link: number | null
  node: number | null
  off: number
  len: number
}
function truthAt(dev: string, t: number): TruthAt | null {
  const T = truth.get(dev)
  if (!T) return null
  const i = lastLE(T.t, t)
  if (i < 0) return null
  if (T.drv[i]) {
    const l = index.linkByEnds.get(linkKey(T.a[i], T.b[i]))
    if (!l) return null
    const p = pointOnLink(index, l.id, T.off[i])!
    return { x: p.x, y: p.y, moving: T.v[i] > 0, link: l.id, node: null, off: T.off[i], len: l.length }
  }
  const n = index.nodeById.get(T.a[i])
  return n ? { x: n.x, y: n.y, moving: false, link: null, node: T.a[i], off: 0, len: 0 } : null
}

/** 계산 자리가 참값과 같은 링크 · 노드인가(노드는 참값이 그 노드에 서 있거나 그 노드에서 50 mm 안) */
function placeMatches(place: MapPlace, tr: TruthAt): boolean {
  if ('link' in place) return tr.link === place.link
  if (tr.node !== null) return tr.node === place.node
  const l = index.linkById.get(tr.link!)!
  return (l.from === place.node && tr.off <= 50) || (l.to === place.node && tr.len - tr.off <= 50)
}

// 분기 노드(나가는 링크 2개 이상)를 지난 시각 — 참값 기준
const diverge = (n: number) => (index.linksFrom.get(n)?.length ?? 0) >= 2
const branchPass = new Map<string, number[]>()
for (const [dev, T] of truth) {
  const out: number[] = []
  for (let i = 1; i < T.n; i++) if (T.drv[i] && T.drv[i - 1] && T.a[i] !== T.a[i - 1] && diverge(T.a[i])) out.push(T.t[i])
  branchPass.set(dev, out)
}

// ---------------------------------------------------------------- 관측 조건(원 로그는 그대로, 계산에 넣는 상태 송신만 거름)
const { events: full } = await readRun(runDir, false)
const { events: changed } = await readRun(runDir, true)
const heard = (e: PositionEvent): PositionEvent => ({ k: 'heard', v: e.v, t: e.t, src: e.src, seq: e.seq })
function everyMs(events: PositionEvent[], interval: number): PositionEvent[] {
  const last = new Map<string, number>()
  return events.map((e) => {
    if (e.k !== 'status') return e
    const k = `${e.v}|${e.src}`
    const p = last.get(k)
    if (p !== undefined && e.t - p < interval) return heard(e)
    last.set(k, e.t)
    return e
  })
}
const conditions: [string, PositionEvent[]][] = [
  ['전체 관측', full],
  ['변경 시에만(개발 로더 방식)', changed],
  ['초당 최대 2회', everyMs(full, 500)],
  ['초당 최대 1회', everyMs(full, 1000)],
  ['2초당 최대 1회', everyMs(full, 2000)],
]
const baseObserved = full.filter((e) => e.k === 'status' || e.k === 'through' || e.k === 'arrival' || e.k === 'at-node').length

const r1 = (x: number) => Math.round(x * 10) / 10
function summarize(xs: number[]) {
  const a = Float64Array.from(xs).sort()
  const q = (p: number) => (a.length ? r1(a[Math.min(a.length - 1, Math.floor(p * (a.length - 1)))]) : NaN)
  return { n: a.length, mean: r1(xs.reduce((s, x) => s + x, 0) / (xs.length || 1)), p50: q(0.5), p95: q(0.95), p99: q(0.99), max: r1(a[a.length - 1] ?? NaN) }
}
const pct = (n: number, d: number) => (d ? Math.round((n / d) * 10000) / 100 : NaN)
const ageBucket = (ms: number) => (ms <= 250 ? '0~0.25초' : ms <= 500 ? '0.25~0.5초' : ms <= 1000 ? '0.5~1초' : ms <= 2000 ? '1~2초' : '2초 넘음')

for (const [name, events] of conditions) {
  const lt = new LiveTracker(index, { maxExtrapolationMs })
  const observed = events.filter((e) => e.k === 'status' || e.k === 'through' || e.k === 'arrival' || e.k === 'at-node').length
  const errs: number[] = []
  const byAge: Record<string, number[]> = {}
  const byVehicle = new Map<string, number[]>()
  const branchErr: number[] = []
  const stopReasons: Record<string, number> = {}
  const cm: Record<string, number> = {}
  let samples = 0
  let noTruth = 0
  let noPos = 0
  let placeOk = 0
  let stateOk = 0
  let movingSamples = 0
  let limited = 0
  let futureUse = 0
  let wrongBranch = 0
  let branchSamples = 0
  let ingestMs = 0
  let queryMs = 0

  if (events.length === 0) throw new Error('실행 폴더에 위치 이벤트가 없습니다')
  let i = 0
  const start = Math.ceil(events[0].t / step) * step
  const end = events[events.length - 1].t
  const ids = [...truth.keys()]
  for (let t = start; t <= end; t += step) {
    const q0 = performance.now()
    while (i < events.length && events[i].t <= t) lt.ingest(events[i++])
    const q1 = performance.now()
    ingestMs += q1 - q0
    const positions = new Map<string, LivePosition>()
    for (const p of lt.positionsAt(t)) positions.set(p.vehicleId, p)
    queryMs += performance.now() - q1
    for (const dev of ids) {
      samples++
      const tr = truthAt(dev, t)
      if (!tr) {
        noTruth++
        continue
      }
      const p = positions.get(dev)
      if (!p) {
        noPos++
        continue
      }
      if (p.observedAt > t || (p.lastHeardAt ?? -Infinity) > t) futureUse++
      const pt = resolvePlace(index, p.place)
      if (!pt) {
        noPos++
        continue
      }
      const err = Math.hypot(pt.x - tr.x, pt.y - tr.y)
      errs.push(err)
      ;(byAge[ageBucket(t - p.observedAt)] ??= []).push(err)
      let ve = byVehicle.get(dev)
      if (!ve) byVehicle.set(dev, (ve = []))
      ve.push(err)
      if (placeMatches(p.place, tr)) placeOk++
      const ok = tr.moving ? p.state === 'moving' : p.state === 'stopped' || p.state === 'waiting'
      if (ok) stateOk++
      const k = `${tr.moving ? 'moving' : 'stopped'}→${p.state}`
      cm[k] = (cm[k] ?? 0) + 1
      if (tr.moving) {
        movingSamples++
        if (p.predictionLimited) limited++
        if (p.stopReason) stopReasons[p.stopReason] = (stopReasons[p.stopReason] ?? 0) + 1
      }
      // 분기 노드를 지난 뒤 1초 안: 오차와 '다른 갈래' 판정
      const bp = branchPass.get(dev)!
      const bi = lastLE(bp, t)
      if (bi >= 0 && t - bp[bi] <= 1000) {
        branchSamples++
        branchErr.push(err)
        if ('link' in p.place && tr.link !== null) {
          const el = index.linkById.get(p.place.link)!
          const tl = index.linkById.get(tr.link)!
          if (el.from === tl.from && el.id !== tl.id) wrongBranch++
        }
      }
    }
  }
  const perVehicleP95 = [...byVehicle.values()].map((e) => summarize(e).p95).sort((a, b) => a - b)
  console.log(
    JSON.stringify({
      condition: name,
      observed,
      reduction: `${r1(100 - (observed / baseObserved) * 100)}%`,
      ingest: lt.stats,
      samples,
      comparable: samples - noTruth,
      noTruthPct: pct(noTruth, samples),
      noPositionPct: pct(noPos, samples - noTruth),
      futureUse,
      error: summarize(errs),
      linkAccuracy: pct(placeOk, errs.length),
      stateAccuracy: pct(stateOk, errs.length),
      confusion: cm,
      movingSamples,
      predictionLimitedPct: pct(limited, movingSamples),
      stopReasonPct: Object.fromEntries(Object.entries(stopReasons).map(([k, v]) => [k, pct(v, movingSamples)])),
      byAge: Object.fromEntries(Object.entries(byAge).map(([k, v]) => [k, summarize(v)])),
      branch: { samples: branchSamples, wrongBranch, wrongBranchPct: pct(wrongBranch, branchSamples), error: summarize(branchErr) },
      perVehicleP95: { min: perVehicleP95[0], median: perVehicleP95[perVehicleP95.length >> 1], max: perVehicleP95[perVehicleP95.length - 1] },
      timing: { ingestUsPerEvent: r1((ingestMs * 1000) / events.length), queryUsPerVehicle: r1((queryMs * 1000) / Math.max(1, samples)) },
    }),
  )
}
