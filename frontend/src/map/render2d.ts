// Canvas 2D 그리기(DSH-514). 레일 층(맵 · 베이 · 설비 · 노드 · 포트)과 위 층(선택 강조 · 차량)을 따로 그려,
// 선택이나 차량만 바뀔 때 레일 층을 다시 그리지 않는다. 화면 밖 객체는 공간 격자로 걸러 그리지 않는다.
// ctx는 devicePixelRatio 변환이 걸린 상태(CSS px 단위)로 받는다.
// DSH-530: 런타임 import 는 확장자를 붙인 순수 모듈만(Node 검사 scripts/check-map-draw-batch.ts 가 이 파일을 그대로 불러온다)
import type { MapSelection, MapScene } from './scene.ts'
import { lodFor } from './scene.ts'
import { vehicleColor, vehicleHollow } from './position/style.ts'
import { GLYPH, SELECTED_SCALE, ohtGlyph, ohtGlyphInto, showStackBadges, showVehicleId, type VehicleIdMode } from './position/vehicleGlyph.ts'
import type { VehicleOnScreen } from './position/vehicleLayer.ts'
import { mapToScreen, visibleBounds, type Size, type Viewport } from './viewport.ts'

export const COLORS = {
  background: '#f8fafc',
  rail: '#6b7a8f',
  interbayRail: '#3f4f66',
  curve: '#c98a2b',
  accent: '#345d90',
  bayFill: ['rgba(102,139,185,0.06)', 'rgba(84,142,125,0.06)'],
  bayStroke: 'rgba(102,139,185,0.25)',
  bayLabel: '#8a97a9',
  selectedBayFill: 'rgba(52,93,144,0.10)',
  selectedBayStroke: '#345d90',
  equipment: '#e3e8ef',
  equipmentStroke: '#c5cfdb',
  node: '#7c899d',
  nodeStop: '#dba043',
  nodeReset: '#548e7d',
  port: '#8a77a8',
  selection: '#e0603a',
  route: 'rgba(224,96,58,0.55)',
  commanded: '#e0603a',
  vehicleLabel: '#3a4a60',
  /** 마우스를 올린 차량의 빛(DSH-524) */
  hoverGlow: 'rgba(63, 111, 224, 0.9)',
} as const

export interface RailLayerOptions {
  selectedBay: string | null
}

export interface DrawStats {
  links: number
  nodes: number
  ports: number
  equipment: number
  ms: number
}

const ids: number[] = []

export function drawRailLayer(
  ctx: CanvasRenderingContext2D,
  scene: MapScene,
  v: Viewport,
  size: Size,
  opts: RailLayerOptions,
): DrawStats {
  const t0 = performance.now()
  const { map } = scene.index
  const lod = lodFor(v)
  const vis = visibleBounds(v, size)
  const stats: DrawStats = { links: 0, nodes: 0, ports: 0, equipment: 0, ms: 0 }

  ctx.fillStyle = COLORS.background
  ctx.fillRect(0, 0, size.width, size.height)

  // 베이 구역. 베이 사이 간선(interbay)은 길고 넓게 겹쳐서 선택했을 때만 칠한다.
  ctx.lineWidth = 1
  ctx.font = '10px Inter, "Malgun Gothic", sans-serif'
  ctx.textBaseline = 'top'
  map.bays.forEach((b, i) => {
    if (!b.bounds || b.bounds.maxX < vis.minX || b.bounds.minX > vis.maxX || b.bounds.maxY < vis.minY || b.bounds.minY > vis.maxY) return
    const selected = b.id === opts.selectedBay
    if (b.kind === 'interbay' && !selected) return
    const [x0, y0] = mapToScreen(v, b.bounds.minX, b.bounds.maxY)
    const [x1, y1] = mapToScreen(v, b.bounds.maxX, b.bounds.minY)
    ctx.fillStyle = selected ? COLORS.selectedBayFill : COLORS.bayFill[i % 2]
    ctx.fillRect(x0, y0, x1 - x0, y1 - y0)
    ctx.strokeStyle = selected ? COLORS.selectedBayStroke : COLORS.bayStroke
    ctx.lineWidth = selected ? 1.5 : 1
    ctx.strokeRect(x0, y0, x1 - x0, y1 - y0)
    if (x1 - x0 > 36 && y1 - y0 > 14) {
      ctx.fillStyle = selected ? COLORS.selectedBayStroke : COLORS.bayLabel
      ctx.fillText(b.id, x0 + 4, y0 + 3)
    }
  })

  // 설비(기준점을 가운데로 본 상자 — 기준점은 원본에 정의 없음)
  if (lod.equipment) {
    ctx.fillStyle = COLORS.equipment
    ctx.strokeStyle = COLORS.equipmentStroke
    ctx.lineWidth = 1
    for (const i of scene.equipmentGrid.query(vis, ids)) {
      const e = map.equipment[i]
      const [x0, y0] = mapToScreen(v, e.x - e.width / 2, e.y + e.height / 2)
      const w = e.width * v.scale
      const h = e.height * v.scale
      ctx.fillRect(x0, y0, w, h)
      ctx.strokeRect(x0, y0, w, h)
      stats.equipment++
    }
  }

  // 레일: 종류별로 한 번에 그린다(직선 · 간선 · 곡선 · 선택한 베이)
  const visibleLinks = scene.linkGrid.query(vis, ids).slice()
  stats.links = visibleLinks.length
  const xy = scene.linkXY
  const selectedBayIdx = opts.selectedBay === null ? -2 : (scene.bayOrder.get(opts.selectedBay) ?? -2)
  const groups: { color: string; width: number; dash: number[]; pick: (i: number) => boolean }[] = [
    { color: COLORS.rail, width: 1.2, dash: [], pick: (i) => !map.links[i].curve && !isInterbay(scene, i) && scene.linkBay[i] !== selectedBayIdx },
    { color: COLORS.interbayRail, width: 2, dash: [], pick: (i) => !map.links[i].curve && isInterbay(scene, i) && scene.linkBay[i] !== selectedBayIdx },
    { color: COLORS.accent, width: 2.2, dash: [], pick: (i) => !map.links[i].curve && scene.linkBay[i] === selectedBayIdx },
    // 곡선: 원본에 형상이 없어 양 끝을 직선으로 잇고 점선으로 구분한다(원호를 지어내지 않는다)
    { color: COLORS.curve, width: 1.6, dash: [4, 3], pick: (i) => map.links[i].curve },
  ]
  for (const g of groups) {
    ctx.beginPath()
    for (const i of visibleLinks) {
      if (!g.pick(i)) continue
      const o = i * 4
      const [ax, ay] = mapToScreen(v, xy[o], xy[o + 1])
      const [bx, by] = mapToScreen(v, xy[o + 2], xy[o + 3])
      ctx.moveTo(ax, ay)
      ctx.lineTo(bx, by)
    }
    ctx.strokeStyle = g.color
    ctx.lineWidth = g.width
    ctx.setLineDash(g.dash)
    ctx.stroke()
  }
  ctx.setLineDash([])

  // 진행 방향 화살표(노드가 보이는 확대에서만)
  if (lod.nodes) {
    ctx.fillStyle = COLORS.rail
    ctx.beginPath()
    for (const i of visibleLinks) {
      const o = i * 4
      const [ax, ay] = mapToScreen(v, xy[o], xy[o + 1])
      const [bx, by] = mapToScreen(v, xy[o + 2], xy[o + 3])
      const len = Math.hypot(bx - ax, by - ay)
      if (len < 28) continue
      const ux = (bx - ax) / len
      const uy = (by - ay) / len
      const mx = (ax + bx) / 2
      const my = (ay + by) / 2
      ctx.moveTo(mx + ux * 4, my + uy * 4)
      ctx.lineTo(mx - ux * 3 - uy * 3, my - uy * 3 + ux * 3)
      ctx.lineTo(mx - ux * 3 + uy * 3, my - uy * 3 - ux * 3)
      ctx.closePath()
    }
    ctx.fill()
  }

  // 노드(ZCU 진입 대기 · 해제 지점은 색으로)
  if (lod.nodes) {
    const nodeIdx = scene.nodeGrid.query(vis, ids).slice()
    stats.nodes = nodeIdx.length
    for (const role of ['none', 'stop', 'reset'] as const) {
      ctx.beginPath()
      for (const i of nodeIdx) {
        const n = map.nodes[i]
        if (n.zcuRole !== role) continue
        const [x, y] = mapToScreen(v, n.x, n.y)
        ctx.moveTo(x + 2.5, y)
        ctx.arc(x, y, 2.5, 0, Math.PI * 2)
      }
      ctx.fillStyle = role === 'stop' ? COLORS.nodeStop : role === 'reset' ? COLORS.nodeReset : COLORS.node
      ctx.fill()
    }
    if (lod.labels) {
      ctx.fillStyle = COLORS.bayLabel
      ctx.textBaseline = 'bottom'
      for (const i of nodeIdx.slice(0, 600)) {
        const n = map.nodes[i]
        const [x, y] = mapToScreen(v, n.x, n.y)
        ctx.fillText(String(n.id), x + 4, y - 2)
      }
    }
  }

  // 포트(추정 위치는 속이 빈 사각형)
  if (lod.ports) {
    const portIdx = scene.portGrid.query(vis, ids)
    stats.ports = portIdx.length
    ctx.fillStyle = COLORS.port
    ctx.strokeStyle = COLORS.port
    ctx.lineWidth = 1
    for (const i of portIdx) {
      const p = map.ports[i]
      const [x, y] = mapToScreen(v, p.x, p.y)
      if (p.estimated) ctx.strokeRect(x - 2, y - 2, 4, 4)
      else ctx.fillRect(x - 2, y - 2, 4, 4)
    }
  }

  stats.ms = performance.now() - t0
  return stats
}

function isInterbay(scene: MapScene, linkIdx: number): boolean {
  const b = scene.linkBay[linkIdx]
  return b >= 0 && scene.index.map.bays[b].kind === 'interbay'
}

/** 위 층: 선택 강조와 차량. 레일 층 위에 투명하게 겹친다. idMode: 차량 번호 · 겹침 대수 표시(vehicleGlyph) */
export function drawOverlayLayer(
  ctx: CanvasRenderingContext2D,
  scene: MapScene,
  v: Viewport,
  size: Size,
  selection: MapSelection | null,
  vehicles: readonly VehicleOnScreen[],
  idMode: VehicleIdMode = 'zoom',
  hoverId: string | null = null,
  kindMarks = true,
) {
  const { index } = scene
  ctx.clearRect(0, 0, size.width, size.height)
  ctx.strokeStyle = COLORS.selection
  ctx.fillStyle = COLORS.selection
  if (selection?.kind === 'link') {
    const l = index.linkById.get(selection.id)
    const a = l && index.nodeById.get(l.from)
    const b = l && index.nodeById.get(l.to)
    if (a && b) {
      const [ax, ay] = mapToScreen(v, a.x, a.y)
      const [bx, by] = mapToScreen(v, b.x, b.y)
      ctx.lineWidth = 4
      ctx.setLineDash(l.curve ? [6, 4] : [])
      ctx.beginPath()
      ctx.moveTo(ax, ay)
      ctx.lineTo(bx, by)
      ctx.stroke()
      ctx.setLineDash([])
      ring(ctx, ax, ay, 4)
      ctx.beginPath()
      ctx.arc(bx, by, 4, 0, Math.PI * 2)
      ctx.fill()
    }
  } else if (selection?.kind === 'node') {
    const n = index.nodeById.get(selection.id)
    if (n) ring(ctx, ...mapToScreen(v, n.x, n.y), 7)
  } else if (selection?.kind === 'port') {
    const p = index.map.ports.find((x) => x.id === selection.id)
    if (p) ring(ctx, ...mapToScreen(v, p.x, p.y), 6)
  } else if (selection?.kind === 'equipment') {
    const e = index.map.equipment.find((x) => x.id === selection.id)
    if (e) {
      const [x0, y0] = mapToScreen(v, e.x - e.width / 2, e.y + e.height / 2)
      ctx.lineWidth = 2
      ctx.strokeRect(x0 - 2, y0 - 2, e.width * v.scale + 4, e.height * v.scale + 4)
    }
  }

  drawVehicles(ctx, scene, v, selection?.kind === 'vehicle' ? selection.id : null, vehicles, idMode, hoverId, kindMarks)
}

/**
 * 차량: 위에서 본 OHT 모양(DSH-524 — 진행 방향으로 긴 차체 + 앞쪽 주행부 띠), 색은 운행 상태(style.ts).
 * 관측 = 진하게 채움, 추정(보간) = 연하게 채우고 점선 테두리, 곡선 링크 위(실제 궤적과 다름) = 테두리 점선,
 * 무수신 · 근거 없음 = 속을 비운 테두리. 고른 차량은 보간 경로와 명령 목적지(◇, 실제 위치 아님)를 함께 그린다.
 * 마우스를 올린 차량(hoverId)은 맨 위에 크게, 빛나게(번짐) 그리고 번호를 붙인다.
 * kindMarks 가 false 면(전체 관제, DSH-524) 관측 · 추정 · 곡선 표시 없이 모두 같은 모양 · 같은 테두리로 상태 색만 다르다(무수신 속 비움은 유지).
 */
function drawVehicles(
  ctx: CanvasRenderingContext2D,
  scene: MapScene,
  v: Viewport,
  selectedId: string | null,
  vehicles: readonly VehicleOnScreen[],
  idMode: VehicleIdMode,
  hoverId: string | null,
  kindMarks: boolean,
) {
  const { index } = scene
  const ppm = pxPerMeterOf(v)
  const selected = vehicles.find((o) => o.position.vehicleId === selectedId)

  if (selected) {
    const p = selected.position
    if (p.estimate) {
      ctx.strokeStyle = COLORS.route
      ctx.lineWidth = 5
      ctx.beginPath()
      for (const id of p.estimate.routeLinks) {
        const l = index.linkById.get(id)
        const a = l && index.nodeById.get(l.from)
        const b = l && index.nodeById.get(l.to)
        if (!a || !b) continue
        const [ax, ay] = mapToScreen(v, a.x, a.y)
        const [bx, by] = mapToScreen(v, b.x, b.y)
        ctx.moveTo(ax, ay)
        ctx.lineTo(bx, by)
      }
      ctx.stroke()
    }
    const c = p.commanded && index.nodeById.get(p.commanded.node)
    if (c) {
      const [cx, cy] = mapToScreen(v, c.x, c.y)
      ctx.strokeStyle = COLORS.commanded
      ctx.lineWidth = 2
      ctx.setLineDash([3, 3])
      ctx.beginPath()
      ctx.moveTo(cx, cy - 8)
      ctx.lineTo(cx + 8, cy)
      ctx.lineTo(cx, cy + 8)
      ctx.lineTo(cx - 8, cy)
      ctx.closePath()
      ctx.stroke()
      ctx.setLineDash([])
      ctx.fillStyle = COLORS.commanded
      ctx.font = '10px Inter, "Malgun Gothic", sans-serif'
      ctx.textBaseline = 'bottom'
      ctx.fillText('명령 목적지', cx + 10, cy - 4)
    }
  }

  ctx.font = '12px Inter, "Malgun Gothic", sans-serif'
  ctx.textBaseline = 'middle'
  const drawOne = (o: VehicleOnScreen, glow: boolean) => {
    const p = o.position
    const isSel = p.vehicleId === selectedId
    const big = isSel || glow
    const hollow = vehicleHollow(p)
    const color = vehicleColor(p)
    const g = ohtGlyph(o.x, o.y, o.hx, o.hy, big)
    // 겹침을 펼쳤으면 실제 자리까지 가는 선
    if (o.stacked > 1) {
      ctx.strokeStyle = 'rgba(58,74,96,0.35)'
      ctx.lineWidth = 1
      ctx.beginPath()
      ctx.moveTo(o.railX, o.railY)
      ctx.lineTo(o.x, o.y)
      ctx.stroke()
    }
    if (glow) {
      // 빛: 같은 모양을 밝은 번짐으로 한 번 더(차량 상태 색은 그대로 두고 둘레만 빛난다)
      ctx.save()
      ctx.shadowColor = COLORS.hoverGlow
      ctx.shadowBlur = 18
      ctx.fillStyle = COLORS.hoverGlow
      fillPoly(ctx, g.body)
      fillPoly(ctx, g.body)
      ctx.restore()
    }
    if (!hollow) {
      ctx.globalAlpha = kindMarks && p.kind === 'estimated' && !glow ? 0.6 : 1
      ctx.fillStyle = color
      fillPoly(ctx, g.body)
      // 앞쪽 주행부 띠: 같은 색을 어둡게 겹쳐 진행 방향을 보인다
      if (g.front.length) {
        ctx.fillStyle = 'rgba(20,30,45,0.35)'
        fillPoly(ctx, g.front)
      }
      ctx.globalAlpha = 1
    }
    ctx.lineWidth = hollow ? 2 : 1.5
    // 전체 관제: 테두리도 상태 색(흰 테두리 없음). 맵 정보: 관측 = 흰 테두리, 추정 · 곡선 위 = 점선
    ctx.strokeStyle = !kindMarks || hollow || p.kind === 'estimated' ? color : '#ffffff'
    ctx.setLineDash(kindMarks && (p.kind === 'estimated' || o.geometryEstimated) ? [2, 2] : [])
    strokePoly(ctx, g.body)
    ctx.setLineDash([])
    const r = (GLYPH.length * (big ? SELECTED_SCALE : 1)) / 2
    if (isSel) ring(ctx, o.x, o.y, r + 4)
    if (showVehicleId(idMode, big, ppm)) {
      ctx.fillStyle = COLORS.vehicleLabel
      ctx.fillText(p.vehicleId, o.x + r + 4, o.y)
    }
  }
  // DSH-530 묶어 그리기: 고르지 · 올리지 않았고 속이 찬 보통 차량(drawOne 이 같은 채움색 · 테두리색 · 굵기 · 실선 · 불투명으로
  // 그릴 차량)은 색 조합별로 한 경로에 모아 채움 · 앞 띠 · 테두리를 한 번씩 그린다 — 차량 5,000대에 그리기 호출 1만 5천 번을 몇 번으로.
  // 꼭짓점은 drawOne 과 같은 ohtGlyphInto 로 계산해 화면 자리 · 모양은 같다. 다른 차량과 겹친 곳의 위아래 순서만 색 묶음 순서를 따른다.
  // 그 밖의 차량(고른 · 마우스 · 속 빈 · 추정 · 곡선 점선)은 지금처럼 하나씩, 묶음 위에 그린다.
  let hovered: VehicleOnScreen | undefined
  const groups = new Map<string, VehicleOnScreen[]>()
  const single: VehicleOnScreen[] = []
  for (const o of vehicles) {
    const p = o.position
    if (p.vehicleId === hoverId) {
      hovered = o
      continue
    }
    if (p.vehicleId === selectedId || vehicleHollow(p) || (kindMarks && (p.kind === 'estimated' || o.geometryEstimated))) {
      single.push(o)
      continue
    }
    const color = vehicleColor(p)
    const key = kindMarks ? `${color}|#ffffff` : `${color}|${color}`
    const g = groups.get(key)
    if (g) g.push(o)
    else groups.set(key, [o])
  }
  drawBatched(ctx, groups, ppm, idMode)
  for (const o of single) drawOne(o, false)
  if (hovered) drawOne(hovered, true)

  // 멀리서 볼 때(펼치지 않음) 3대 이상 겹친 곳에 대수 표시 — 확대하면 펼쳐지고, 같은 곳을 다시 누르면 다음 차량.
  // 전체 관제('on' · 'off')에서는 그리지 않는다(DSH-524)
  if (!showStackBadges(idMode)) return
  ctx.font = 'bold 11px Inter, "Malgun Gothic", sans-serif'
  ctx.textAlign = 'center'
  const badged = new Set<string>()
  for (const o of vehicles) {
    if (o.stacked < 3 || o.x !== o.railX || o.y !== o.railY) continue
    const k = `${Math.round(o.x / 7)},${Math.round(o.y / 7)}`
    if (badged.has(k)) continue
    badged.add(k)
    const label = String(o.stacked)
    const w = 8 + label.length * 6.5
    ctx.fillStyle = 'rgba(40,53,74,0.85)'
    ctx.fillRect(o.x + 4, o.y - 15, w, 13)
    ctx.fillStyle = '#ffffff'
    ctx.fillText(label, o.x + 4 + w / 2, o.y - 8.5)
  }
  ctx.textAlign = 'start'
}

const pxPerMeterOf = (v: Viewport) => v.scale * 1000

/** DSH-530 묶어 그리기용 꼭짓점 칸(차량마다 새 배열을 만들지 않게) */
const BODY = new Float64Array(8)
const FRONT = new Float64Array(8)
/** 한 경로에 넣는 차량 수(실측으로 정한다) */
export const BATCH = 32

function tracePoly(ctx: CanvasRenderingContext2D, pts: Float64Array) {
  ctx.moveTo(pts[0], pts[1])
  ctx.lineTo(pts[2], pts[3])
  ctx.lineTo(pts[4], pts[5])
  ctx.lineTo(pts[6], pts[7])
  ctx.closePath()
}

/**
 * DSH-530 보통 차량을 색 조합(채움|테두리)별로 한 번에 그린다. drawOne(o, false)이 보통 차량에 하는 것과 같은 순서 ·
 * 같은 값: 겹침 선(펼친 경우) → 차체 채움 → 앞 띠(rgba(20,30,45,0.35)) → 차체 테두리(굵기 1.5 · 실선) → 번호.
 */
function drawBatched(ctx: CanvasRenderingContext2D, groups: ReadonlyMap<string, readonly VehicleOnScreen[]>, ppm: number, idMode: VehicleIdMode) {
  if (groups.size === 0) return
  ctx.globalAlpha = 1
  ctx.setLineDash([])
  // 겹침을 펼친 차량의 실제 자리까지 가는 선(펼치지 않았으면 길이 0이라 그리지 않는다)
  ctx.strokeStyle = 'rgba(58,74,96,0.35)'
  ctx.lineWidth = 1
  ctx.beginPath()
  let lines = 0
  for (const g of groups.values()) {
    for (const o of g) {
      if (o.stacked > 1 && (o.x !== o.railX || o.y !== o.railY)) {
        ctx.moveTo(o.railX, o.railY)
        ctx.lineTo(o.x, o.y)
        lines++
      }
    }
  }
  if (lines) ctx.stroke()
  for (const [key, g] of groups) {
    const bar = key.indexOf('|')
    const fill = key.slice(0, bar)
    const stroke = key.slice(bar + 1)
    // 한 경로에 수천 대를 넣으면 브라우저가 그 경로를 채우는 데 오히려 오래 걸린다.
    // BATCH 대씩 끊어 채움 · 앞 띠 · 테두리를 그린다
    for (let i = 0; i < g.length; i += BATCH) {
      const end = Math.min(g.length, i + BATCH)
      ctx.fillStyle = fill
      ctx.beginPath()
      for (let j = i; j < end; j++) {
        const o = g[j]
        ohtGlyphInto(BODY, FRONT, o.x, o.y, o.hx, o.hy)
        tracePoly(ctx, BODY)
      }
      ctx.fill()
      ctx.fillStyle = 'rgba(20,30,45,0.35)'
      ctx.beginPath()
      let fronts = 0
      for (let j = i; j < end; j++) {
        const o = g[j]
        if (ohtGlyphInto(BODY, FRONT, o.x, o.y, o.hx, o.hy)) {
          tracePoly(ctx, FRONT)
          fronts++
        }
      }
      if (fronts) ctx.fill()
      ctx.strokeStyle = stroke
      ctx.lineWidth = 1.5
      ctx.beginPath()
      for (let j = i; j < end; j++) {
        const o = g[j]
        ohtGlyphInto(BODY, FRONT, o.x, o.y, o.hx, o.hy)
        tracePoly(ctx, BODY)
      }
      ctx.stroke()
    }
  }
  if (showVehicleId(idMode, false, ppm)) {
    const r = GLYPH.length / 2
    ctx.fillStyle = COLORS.vehicleLabel
    for (const g of groups.values()) for (const o of g) ctx.fillText(o.position.vehicleId, o.x + r + 4, o.y)
  }
}

function polyPath(ctx: CanvasRenderingContext2D, pts: readonly number[]) {
  ctx.beginPath()
  ctx.moveTo(pts[0], pts[1])
  for (let i = 2; i < pts.length; i += 2) ctx.lineTo(pts[i], pts[i + 1])
  ctx.closePath()
}

function fillPoly(ctx: CanvasRenderingContext2D, pts: readonly number[]) {
  polyPath(ctx, pts)
  ctx.fill()
}

function strokePoly(ctx: CanvasRenderingContext2D, pts: readonly number[]) {
  polyPath(ctx, pts)
  ctx.stroke()
}

function ring(ctx: CanvasRenderingContext2D, x: number, y: number, r: number) {
  ctx.lineWidth = 2
  ctx.beginPath()
  ctx.arc(x, y, r, 0, Math.PI * 2)
  ctx.stroke()
}
