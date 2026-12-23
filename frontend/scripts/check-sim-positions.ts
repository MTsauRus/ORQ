// DSH-514 로컬 검증(실제 맵 · 시뮬레이터 로그, 저장소 밖 데이터): 로그 → 차량 위치를 계산해 경로 복원 · 위치 등급 · 레일 밖 여부를 센다.
// 출력은 건수 · 비율 · 시간뿐이다(번호 · 좌표 · 원문 없음).
//   node scripts/check-sim-positions.ts <RailMap JSON> <data/ 아래 실행 폴더> [--no-thin] [--step=500] [--drop-status]
// --drop-status: 상태 송신(주기 로그)을 빼고 계산 — 조회 API에서 노이즈(주기 로그)를 숨겼을 때처럼 관측이 드문 경우
import { readFileSync } from 'node:fs'

import { readRun } from '../dev/simLogs.ts'
import { evaluatePositions, positionsAt } from '../src/map/position/estimator.ts'
import { buildTimelines } from '../src/map/position/timeline.ts'
import { indexRailMap } from '../src/map/railMapIndex.ts'
import { parseRailMap } from '../src/map/validate.ts'

const [mapFile, runDir, ...opts] = process.argv.slice(2)
if (!mapFile || !runDir) {
  console.error('usage: node scripts/check-sim-positions.ts <map.json> <run dir> [--no-thin] [--step=500]')
  process.exit(2)
}
const thin = !opts.includes('--no-thin')
const step = Number(opts.find((o) => o.startsWith('--step='))?.slice(7) ?? 500)
const dropStatus = opts.includes('--drop-status')

const index = indexRailMap(parseRailMap(JSON.parse(readFileSync(mapFile, 'utf8'))))
const { events: all, stats: read } = await readRun(runDir, thin)
const events = dropStatus ? all.filter((e) => e.k !== 'status') : all
const t0 = performance.now()
const { timelines, summary } = buildTimelines(index, events)
const buildMs = performance.now() - t0
const pct = (n: number, d: number) => (d ? `${((n / d) * 100).toFixed(2)}%` : '-')

console.log('읽기', { files: read.files, lines: read.lines, invalidLines: read.invalidLines, invalidEvents: read.invalidEvents, positionEvents: read.positionEvents, duplicates: read.duplicates, statusThinned: read.statusThinned, ms: read.ms })
console.log('타임라인', { vehicles: summary.vehicles, anchors: summary.anchors, unknownRefs: summary.unknownRefs, staleDropped: summary.staleDropped, spanSec: Math.round((summary.end - summary.start) / 1000), buildMs: Math.round(buildMs) })

const e0 = performance.now()
const s = evaluatePositions(index, timelines.values(), summary.start, summary.end, step)
const evalMs = performance.now() - e0
const pairTotal = Object.values(s.pairs).reduce((a, b) => a + b, 0)
const pairFail = Object.entries(s.pairs).filter(([k]) => k.startsWith('fail') || k === 'none').reduce((a, [, v]) => a + v, 0)
console.log('관측 쌍 경로', { total: pairTotal, restored: pct(pairTotal - pairFail, pairTotal), bySource: Object.fromEntries(Object.entries(s.pairs).map(([k, v]) => [k, `${v} (${pct(v, pairTotal)})`])) })
console.log('위치 표본', {
  stepMs: step,
  samples: s.samples,
  observed: pct(s.observed, s.samples),
  estimated: pct(s.estimated, s.samples),
  held: s.held,
  states: Object.fromEntries(Object.entries(s.states).map(([k, v]) => [k, pct(v, s.samples)])),
  offRail: s.offRail,
  evalMs: Math.round(evalMs),
})

// 한 시각 전체 차량 위치 계산 시간(재생 한 프레임 분량)
const mid = (summary.start + summary.end) / 2
let n = 0
const f0 = performance.now()
for (let k = 0; k < 200; k++) n = positionsAt(index, timelines.values(), mid + k * 37).length
console.log('프레임당 위치 계산', { vehicles: n, msPerFrame: ((performance.now() - f0) / 200).toFixed(3) })
