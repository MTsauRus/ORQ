// DSH-514 4단계 로컬 비교(실제 맵 · 시뮬레이터 로그, 저장소 밖 데이터): 같은 실행을
//   A. 개발용 로그 로더(로그 파일, 상태 송신 줄이지 않음)
//   B. ClickHouse → 조회 API(POST /api/v1/logs/search/legacy, 화면과 같은 어댑터)
// 로 계산해 이벤트 · 타임라인 · 1초 간격 위치를 비교한다. 출력은 건수 · 비율 · 시간뿐(번호 · 좌표 · 원문 없음). JSON 한 덩어리.
//   node scripts/check-api-positions.ts <RailMap JSON> <실행 폴더> <API 기준 URL> <from ISO> <to ISO> <차량 ID,…> [--queries=default|with-oht|seq-all|no-pause]
import { readFileSync } from 'node:fs'

import { readRun } from '../dev/simLogs.ts'
import { POSITION_QUERIES, STORED_LIMITS, fetchStoredEvents } from '../src/map/position/apiSource.ts'
import { evaluatePositions, positionsAt } from '../src/map/position/estimator.ts'
import type { PositionEvent } from '../src/map/position/normalize.ts'
import { buildTimelines, type VehicleTimeline } from '../src/map/position/timeline.ts'
import { indexRailMap } from '../src/map/railMapIndex.ts'
import { parseRailMap } from '../src/map/validate.ts'

const [mapFile, runDir, apiBase, fromIso, toIso, deviceList, ...opts] = process.argv.slice(2)
const mode = (opts.find((o) => o.startsWith('--queries=')) ?? '--queries=default').split('=')[1]
const queries =
  mode === 'with-oht'
    ? [...POSITION_QUERIES, { step: 'SIDEB', logTypes: ['SIDEB'] }]
    : mode === 'seq-all'
      ? [POSITION_QUERIES[0], { step: 'MAIN_A 전체', logTypes: ['MAIN_A'] }]
      : mode === 'no-pause'
        ? [POSITION_QUERIES[0]]
        : POSITION_QUERIES
const from = Date.parse(fromIso)
const to = Date.parse(toIso)
const devices = deviceList.split(',')
const index = indexRailMap(parseRailMap(JSON.parse(readFileSync(mapFile, 'utf8'))))
const out: Record<string, unknown> = { mode, devices: devices.length, minutes: (to - from) / 60_000 }

// A. 로그 파일(줄이지 않음) → 같은 차량 · 같은 구간만
const a0 = performance.now()
const dev = await readRun(runDir, false)
const A = dev.events.filter((e) => devices.includes(e.v) && e.t >= from && e.t < to)
out.devMs = Math.round(performance.now() - a0)

// B. 조회 API(화면과 같은 어댑터 · 같은 상한)
const b = await fetchStoredEvents({ deviceIds: devices, from, to }, { signal: new AbortController().signal, baseUrl: apiBase, queries, limits: { ...STORED_LIMITS.request, maxRequests: 100_000, maxRows: 10_000_000 } })
const B = b.events
out.api = { outcome: b.outcome, message: b.message, ...b.stats }

// 1. 이벤트: 종류별 · 차량별 건수와 내용(출처 파일 · 입력 순서는 빼고) 비교
const body = (e: PositionEvent) => {
  const { src: _s, seq: _q, ...rest } = e
  return JSON.stringify(rest)
}
const kinds = (es: PositionEvent[]) => es.reduce<Record<string, number>>((m, e) => ((m[e.k] = (m[e.k] ?? 0) + 1), m), {})
out.eventsA = { total: A.length, ...kinds(A) }
out.eventsB = { total: B.length, ...kinds(B) }
const multiset = (es: PositionEvent[]) => es.reduce((m, e) => m.set(body(e), (m.get(body(e)) ?? 0) + 1), new Map<string, number>())
const mA = multiset(A)
const mB = multiset(B)
const diffKinds: Record<string, { onlyA: number; onlyB: number }> = {}
for (const n of new Set([...mA.keys(), ...mB.keys()])) {
  const d = (mA.get(n) ?? 0) - (mB.get(n) ?? 0)
  if (d === 0) continue
  const kind = JSON.parse(n).k as string
  diffKinds[kind] ??= { onlyA: 0, onlyB: 0 }
  if (d > 0) diffKinds[kind].onlyA += d
  else diffKinds[kind].onlyB -= d
}
out.eventDiff = diffKinds
const perVehicle = devices.filter((v) => A.filter((e) => e.v === v).length !== B.filter((e) => e.v === v).length)
out.vehiclesWithCountDiff = perVehicle.length

// 2. 타임라인(관측 · 복원 경로 · 명령 · 대기 · 일시정지)
const ta = buildTimelines(index, A)
const tb = buildTimelines(index, B)
const tl = (m: Map<string, VehicleTimeline>, v: string) => m.get(v)
const parts = ['anchors', 'routes', 'commands', 'waits', 'pauses', 'heard'] as const
const timelineDiff: Record<string, number> = {}
for (const v of devices) {
  const x = tl(ta.timelines, v)
  const y = tl(tb.timelines, v)
  for (const p of parts) if (JSON.stringify(x?.[p]) !== JSON.stringify(y?.[p])) timelineDiff[p] = (timelineDiff[p] ?? 0) + 1
}
out.timelineVehiclesDiff = timelineDiff
out.summaryA = { ...ta.summary }
out.summaryB = { ...tb.summary }

// 3. 1초 간격 재생 위치(자리 · 근거 · 상태 · 보간 경로 · 보간 안 한 이유) — 같은 시각 축
const start = Math.min(ta.summary.start, tb.summary.start)
const end = Math.max(ta.summary.end, tb.summary.end)
const la = [...ta.timelines.values()]
const lb = [...tb.timelines.values()]
let samples = 0
const posDiff: Record<string, number> = {}
for (let t = start; t <= end; t += 1000) {
  const pa = new Map(positionsAt(index, la, t).map((p) => [p.vehicleId, p]))
  const pb = new Map(positionsAt(index, lb, t).map((p) => [p.vehicleId, p]))
  for (const v of devices) {
    samples++
    const x = pa.get(v)
    const y = pb.get(v)
    if (!x && !y) continue
    if (!x || !y) {
      posDiff.presence = (posDiff.presence ?? 0) + 1
      continue
    }
    if (JSON.stringify(x.place) !== JSON.stringify(y.place)) posDiff.place = (posDiff.place ?? 0) + 1
    if (x.kind !== y.kind) posDiff.kind = (posDiff.kind ?? 0) + 1
    if (x.state !== y.state) posDiff.state = (posDiff.state ?? 0) + 1
    if (x.issue !== y.issue) posDiff.issue = (posDiff.issue ?? 0) + 1
    if (JSON.stringify(x.estimate?.routeLinks) !== JSON.stringify(y.estimate?.routeLinks) || x.estimate?.routeSource !== y.estimate?.routeSource) posDiff.route = (posDiff.route ?? 0) + 1
    if (JSON.stringify(x.commanded) !== JSON.stringify(y.commanded)) posDiff.commanded = (posDiff.commanded ?? 0) + 1
    if (JSON.stringify(x) !== JSON.stringify(y)) posDiff.anyField = (posDiff.anyField ?? 0) + 1
  }
}
out.positionSamples = samples
out.positionDiff = posDiff

// 4. 관측 · 추정 비율과 경로 출처(같은 기준 함수)
const pct = (n: number, d: number) => (d ? Number(((n / d) * 100).toFixed(2)) : 0)
const ratios = (s: ReturnType<typeof evaluatePositions>) => {
  const pairs = Object.values(s.pairs).reduce((x, y) => x + y, 0)
  const fail = Object.entries(s.pairs).filter(([k]) => k.startsWith('fail') || k === 'none').reduce((x, [, n]) => x + n, 0)
  return { samples: s.samples, observedPct: pct(s.observed, s.samples), estimatedPct: pct(s.estimated, s.samples), offRail: s.offRail, pairs, restoredPct: pct(pairs - fail, pairs), held: s.held }
}
out.ratiosA = ratios(evaluatePositions(index, ta.timelines.values(), start, end, 1000))
out.ratiosB = ratios(evaluatePositions(index, tb.timelines.values(), start, end, 1000))
console.log(JSON.stringify(out))
