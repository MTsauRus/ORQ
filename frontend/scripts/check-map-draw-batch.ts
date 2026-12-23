/// <reference lib="dom" />
// DSH-530 2D 차량 묶어 그리기 · 칸 키 검사(계약 맵 · 지어낸 위치 2,000대). 실행: npm run test:map
// 1) layoutVehicles 의 숫자 칸 키가 예전 문자열 칸 키와 같은 차량을 묶는다(겹친 대수 · 펼친 자리 같음).
// 2) drawOverlayLayer 가 묶어 그려도 차량마다 drawOne 과 같은 꼭짓점(ohtGlyph)을 같은 채움색 · 테두리색으로 그린다 — 화면 자리가 바뀌지 않는다.
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'

import type { VehiclePosition } from '../src/map/position/model.ts'
import { vehicleColor, vehicleHollow } from '../src/map/position/style.ts'
import { ohtGlyph } from '../src/map/position/vehicleGlyph.ts'
import { STACK_RADIUS, layoutVehicles, type VehicleOnScreen } from '../src/map/position/vehicleLayer.ts'
import { indexRailMap } from '../src/map/railMapIndex.ts'
import { drawOverlayLayer } from '../src/map/render2d.ts'
import { buildScene } from '../src/map/scene.ts'
import { parseRailMap } from '../src/map/validate.ts'
import type { Viewport } from '../src/map/viewport.ts'

const CONTRACT = new URL('../../backend/src/test/resources/map/rail-map-contract.json', import.meta.url)
const index = indexRailMap(parseRailMap(JSON.parse(readFileSync(CONTRACT, 'utf8'))))
const scene = buildScene(index)
const SIZE = { width: 1200, height: 900 }
let passed = 0
function check(name: string, fn: () => void) {
  fn()
  passed++
  console.log(`ok - ${name}`)
}

// 고정 씨앗 의사 난수(결과가 실행마다 같게)
let seed = 42
const rnd = () => ((seed = (seed * 1103515245 + 12345) % 2147483648) / 2147483648)
const LINKS = [300001, 300002, 300003, 300004, 300005]
const LENGTH: Record<number, number> = { 300001: 3000, 300002: 4000, 300003: 3000, 300004: 4000, 300005: 5000 }
const STATES = ['moving', 'stopped', 'waiting', 'offline', 'unknown'] as const
const CONTROLS = ['abnormal', 'normal', 'waiting', 'silent', 'unknown'] as const

function fleet(n: number): VehiclePosition[] {
  const out: VehiclePosition[] = []
  for (let i = 1; i <= n; i++) {
    const link = LINKS[Math.floor(rnd() * LINKS.length)]
    // 몇 대는 같은 자리에 겹치게(오프셋을 100mm 단위로)
    const offset = Math.floor((rnd() * LENGTH[link]) / 100) * 100
    out.push({
      vehicleId: `OHT-${String(i).padStart(4, '0')}`,
      kind: rnd() < 0.1 ? 'estimated' : 'observed',
      place: rnd() < 0.05 ? { node: 1 + Math.floor(rnd() * 4) } : { link, offset },
      at: 0,
      observedAt: 0,
      state: STATES[Math.floor(rnd() * STATES.length)],
      control: CONTROLS[Math.floor(rnd() * CONTROLS.length)],
      headingLink: rnd() < 0.9 ? link : undefined,
    } as VehiclePosition)
  }
  return out
}

/** 예전(문자열 칸 키) 묶음: 펼치기 전 자리(railX, railY)로 같은 칸인 차량 수 */
function stackedByStringKey(layout: readonly VehicleOnScreen[]): Map<string, number> {
  const cells = new Map<string, string[]>()
  for (const o of layout) {
    const k = `${Math.round(o.railX / STACK_RADIUS)},${Math.round(o.railY / STACK_RADIUS)}`
    const c = cells.get(k)
    if (c) c.push(o.position.vehicleId)
    else cells.set(k, [o.position.vehicleId])
  }
  const out = new Map<string, number>()
  for (const ids of cells.values()) for (const id of ids) out.set(id, ids.length)
  return out
}

const VIEWS: Viewport[] = [
  { left: -500, top: 4500, scale: 0.2 }, // 전체 보기(펼치지 않음)
  { left: 500, top: 3000, scale: 0.02 }, // 확대(펼침)
]

check('칸 키: 숫자 키로 묶은 겹친 대수가 예전 문자열 키와 같다(전체 보기 · 확대, 2,000대)', () => {
  const positions = fleet(2000)
  for (const v of VIEWS) {
    const layout = layoutVehicles(index, v, SIZE, positions)
    assert.ok(layout.length > 100)
    const expected = stackedByStringKey(layout)
    for (const o of layout) assert.equal(o.stacked, expected.get(o.position.vehicleId), o.position.vehicleId)
  }
})

/** 그리기 호출을 기록하는 가짜 2D 문맥: 채움 · 테두리마다 그때 경로의 사각형(꼭짓점 8개)과 색 */
function recorder() {
  const fills: { style: string; poly: number[] }[] = []
  const strokes: { style: string; width: number; dash: string; poly: number[] }[] = []
  let path: number[][] = []
  let cur: number[] = []
  let dash: number[] = []
  const ctx: Record<string, unknown> = {
    fillStyle: '', strokeStyle: '', lineWidth: 1, globalAlpha: 1, font: '', textBaseline: '', textAlign: '', shadowColor: '', shadowBlur: 0,
    clearRect() {}, save() {}, restore() {}, fillRect() {}, strokeRect() {}, fillText() {}, arc() {},
    setLineDash(d: number[]) { dash = d },
    beginPath() { path = []; cur = [] },
    moveTo(x: number, y: number) { cur = [x, y]; path.push(cur) },
    lineTo(x: number, y: number) { cur.push(x, y) },
    closePath() {},
    fill() { for (const p of path) if (p.length === 8) fills.push({ style: String(ctx.fillStyle), poly: p.slice() }) },
    stroke() { for (const p of path) if (p.length === 8) strokes.push({ style: String(ctx.strokeStyle), width: Number(ctx.lineWidth), dash: dash.join(','), poly: p.slice() }) },
  }
  return { ctx: ctx as unknown as CanvasRenderingContext2D, fills, strokes }
}

const key = (style: string, poly: readonly number[]) => `${style}|${poly.join(',')}`

for (const kindMarks of [false, true]) {
  check(`묶어 그리기: 차량마다 drawOne 과 같은 꼭짓점 · 채움색 · 테두리색(kindMarks=${kindMarks}, 전체 보기 · 확대)`, () => {
    const positions = fleet(2000)
    for (const v of VIEWS) {
      const layout = layoutVehicles(index, v, SIZE, positions)
      const { ctx, fills, strokes } = recorder()
      drawOverlayLayer(ctx, scene, v, SIZE, null, layout, 'off', null, kindMarks)
      const fillSet = new Map<string, number>()
      for (const f of fills) fillSet.set(key(f.style, f.poly), (fillSet.get(key(f.style, f.poly)) ?? 0) + 1)
      const strokeSet = new Set(strokes.map((s) => `${key(s.style, s.poly)}|${s.width}|${s.dash}`))
      let checked = 0
      for (const o of layout) {
        const p = o.position
        const color = vehicleColor(p)
        const hollow = vehicleHollow(p)
        const g = ohtGlyph(o.x, o.y, o.hx, o.hy, false)
        // drawOne 규칙 그대로: 속 빈 차량은 채우지 않고, 테두리는 상태 색(관측 · kindMarks 면 흰색), 굵기 2(속 빈) · 1.5
        if (!hollow) assert.ok(fillSet.has(key(color, g.body)), `fill ${p.vehicleId}`)
        const strokeStyle = !kindMarks || hollow || p.kind === 'estimated' ? color : '#ffffff'
        const dashed = kindMarks && (p.kind === 'estimated' || o.geometryEstimated) ? '2,2' : ''
        assert.ok(strokeSet.has(`${key(strokeStyle, g.body)}|${hollow ? 2 : 1.5}|${dashed}`), `stroke ${p.vehicleId}`)
        checked++
      }
      assert.equal(checked, layout.length)
    }
  })
}

console.log(`\n${passed} passed`)
