import { useEffect, useRef, useState } from 'react'
import type { TourEngine } from '../map/tour/tourEngine'

// DSH-531 3D 견학 2D 부감 지도(🗺 모달). 레일은 처음 한 번 그려 둔 그림을 쓰고, 차량 점 · 내 자리(시선 방향 부채꼴) · 고른 차량만
// 초당 30번 다시 그린다(3D 는 매 프레임 — 지도는 30번이면 충분하고, 점은 같은 색끼리 모아 그린다. ).
// 차량 점 근처(10px)를 누르면 그 차량을 고르고, 빈 곳을 누르면 3D 시점을 그 자리로 옮긴다.
// 마우스 휠로 커서 자리를 중심으로 확대 · 축소, 끌어서 지도를 옮긴다(리뷰 2026-11-13). 끌다 놓은 것은 누름으로 치지 않는다.

const FPS_MS = 1000 / 30
const PICK_PX = 10
const ZOOM_MAX = 40
/** 이만큼(px) 넘게 움직이면 끌기(누름 아님) */
const DRAG_PX = 4

interface Frame {
  engine: TourEngine
  /** 레일 선(확대 1배 지도 좌표) — 확대 · 이동은 그릴 때 변환으로 */
  rails: Path2D
  toX: (x: number) => number
  toY: (z: number) => number
  /** 확대 1배 지도 좌표(px) → 장면 x · z */
  fromXY: (px: number, py: number) => [number, number]
  /** 마지막으로 그린 차량 점(화면 px) — 누른 차량 찾기 */
  dots: { id: string; x: number; y: number }[]
}

export default function TourMinimap({
  getEngine,
  selected,
  width,
  height,
  onPickVehicle,
  onPickPoint,
}: {
  getEngine: () => TourEngine | null
  selected: string | null
  /** 그림 크기(px). 주지 않으면 부모 칸(모달 본문)에 맞추고 칸이 바뀌면 다시 그린다 */
  width?: number
  height?: number
  onPickVehicle: (id: string) => void
  onPickPoint: (x: number, z: number) => void
}) {
  const canvas = useRef<HTMLCanvasElement>(null)
  const [box, setBox] = useState<{ w: number; h: number } | null>(null)
  const W = width ?? box?.w ?? 0
  const H = height ?? box?.h ?? 0
  useEffect(() => {
    if (width !== undefined && height !== undefined) return
    const parent = canvas.current?.parentElement
    if (!parent) return
    const ro = new ResizeObserver(([e]) => {
      const w = Math.floor(e.contentRect.width)
      const h = Math.floor(e.contentRect.height)
      setBox((b) => (b && b.w === w && b.h === h ? b : { w, h }))
    })
    ro.observe(parent)
    return () => ro.disconnect()
  }, [width, height])
  const selRef = useRef(selected)
  const pickRef = useRef({ onPickVehicle, onPickPoint })
  useEffect(() => {
    selRef.current = selected
    pickRef.current = { onPickVehicle, onPickPoint }
  }, [selected, onPickVehicle, onPickPoint])

  useEffect(() => {
    const c = canvas.current
    if (!c || W <= 0 || H <= 0) return
    const dpr = Math.min(window.devicePixelRatio || 1, 2)
    c.width = W * dpr
    c.height = H * dpr
    const ctx = c.getContext('2d')
    if (!ctx) return
    let frame: Frame | null = null
    /** 엔진이 생기면 한 번: 맵 범위 → 지도 좌표, 레일 그림 */
    const init = (engine: TourEngine): Frame => {
      const ex = engine.extent
      const pad = 10
      const s = Math.min((W - pad * 2) / Math.max(1, ex.maxX - ex.minX), (H - pad * 2) / Math.max(1, ex.maxZ - ex.minZ))
      const ox = pad + (W - pad * 2 - (ex.maxX - ex.minX) * s) / 2
      const oz = pad + (H - pad * 2 - (ex.maxZ - ex.minZ) * s) / 2
      const toX = (x: number) => ox + (x - ex.minX) * s
      const toY = (z: number) => oz + (z - ex.minZ) * s
      const rails = new Path2D()
      engine.forEachRailPath((pts) => {
        rails.moveTo(toX(pts[0]), toY(pts[2]))
        for (let i = 3; i < pts.length; i += 3) rails.lineTo(toX(pts[i]), toY(pts[i + 2]))
      })
      return { engine, rails, toX, toY, fromXY: (px, py) => [ex.minX + (px - ox) / s, ex.minZ + (py - oz) / s], dots: [] }
    }
    // 보기: 화면 = 지도 × k + (tx, ty). 지도가 칸 밖으로 다 나가지 않게 이동을 막는다(1배면 가운데 그대로)
    const view = { k: 1, tx: 0, ty: 0 }
    const clampView = () => {
      view.k = Math.max(1, Math.min(ZOOM_MAX, view.k))
      view.tx = Math.min(0, Math.max(W - W * view.k, view.tx))
      view.ty = Math.min(0, Math.max(H - H * view.k, view.ty))
    }
    let raf = 0
    let last = 0
    const draw = (now: number) => {
      raf = requestAnimationFrame(draw)
      if (now - last < FPS_MS) return
      last = now
      const engine = getEngine()
      if (!engine) return
      if (!frame || frame.engine !== engine) frame = init(engine)
      const f = frame
      ctx.setTransform(1, 0, 0, 1, 0, 0)
      ctx.clearRect(0, 0, c.width, c.height)
      const { k, tx, ty } = view
      ctx.setTransform(dpr * k, 0, 0, dpr * k, dpr * tx, dpr * ty)
      ctx.strokeStyle = 'rgba(86, 96, 107, 0.6)'
      ctx.lineWidth = 1 / k
      ctx.stroke(f.rails)
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0)
      const byColor = new Map<string, number[]>()
      const sel = selRef.current
      let selXY: [number, number] | null = null
      f.dots.length = 0
      engine.forEachVehicle((id, x, z, color) => {
        const px = f.toX(x) * k + tx
        const py = f.toY(z) * k + ty
        f.dots.push({ id, x: px, y: py })
        if (id === sel) selXY = [px, py]
        let a = byColor.get(color)
        if (!a) byColor.set(color, (a = []))
        a.push(px, py)
      })
      // 확대하면 점도 조금 크게(최대 8px)
      const dot = Math.min(8, 3.2 * Math.sqrt(k))
      for (const [color, a] of byColor) {
        ctx.fillStyle = color
        for (let i = 0; i < a.length; i += 2) ctx.fillRect(a[i] - dot / 2, a[i + 1] - dot / 2, dot, dot)
      }
      if (selXY) {
        ctx.strokeStyle = '#1d2227'
        ctx.lineWidth = 2
        ctx.beginPath()
        ctx.arc(selXY[0], selXY[1], 7, 0, Math.PI * 2)
        ctx.stroke()
      }
      const cam = engine.cameraView()
      const cx = f.toX(cam.x) * k + tx
      const cy = f.toY(cam.z) * k + ty
      const ang = Math.atan2(-Math.sin(cam.yaw), Math.cos(cam.yaw))
      ctx.fillStyle = 'rgba(29, 34, 39, 0.18)'
      ctx.beginPath()
      ctx.moveTo(cx, cy)
      ctx.arc(cx, cy, 34, ang - 0.5, ang + 0.5)
      ctx.closePath()
      ctx.fill()
      ctx.fillStyle = '#1d2227'
      ctx.beginPath()
      ctx.arc(cx, cy, 4.5, 0, Math.PI * 2)
      ctx.fill()
    }
    raf = requestAnimationFrame(draw)
    /** 마우스 자리 → 칸 안 px */
    const local = (e: MouseEvent): [number, number] => {
      const r = c.getBoundingClientRect()
      return [(e.clientX - r.left) * (W / r.width), (e.clientY - r.top) * (H / r.height)]
    }
    const onWheel = (e: WheelEvent) => {
      e.preventDefault()
      const [px, py] = local(e)
      const k0 = view.k
      view.k = Math.max(1, Math.min(ZOOM_MAX, k0 * Math.exp(-e.deltaY * 0.0015)))
      // 커서 아래 지도 점이 그대로 커서 아래에 남게
      view.tx = px - (px - view.tx) * (view.k / k0)
      view.ty = py - (py - view.ty) * (view.k / k0)
      clampView()
      last = 0
    }
    let press: { x: number; y: number; tx: number; ty: number; moved: boolean } | null = null
    const onDown = (e: PointerEvent) => {
      if (e.button !== 0) return
      const [px, py] = local(e)
      press = { x: px, y: py, tx: view.tx, ty: view.ty, moved: false }
      c.setPointerCapture(e.pointerId)
    }
    const onMove = (e: PointerEvent) => {
      if (!press) return
      const [px, py] = local(e)
      if (!press.moved && Math.hypot(px - press.x, py - press.y) < DRAG_PX) return
      press.moved = true
      c.style.cursor = 'grabbing'
      view.tx = press.tx + (px - press.x)
      view.ty = press.ty + (py - press.y)
      clampView()
      last = 0
    }
    const onUp = (e: PointerEvent) => {
      const p = press
      press = null
      c.style.cursor = ''
      if (c.hasPointerCapture(e.pointerId)) c.releasePointerCapture(e.pointerId)
      if (p && !p.moved) pick(e)
    }
    const pick = (e: MouseEvent) => {
      if (!frame) return
      const [px, py] = local(e)
      let best: string | null = null
      let bestD = PICK_PX
      for (const d of frame.dots) {
        const dd = Math.hypot(d.x - px, d.y - py)
        if (dd <= bestD) {
          best = d.id
          bestD = dd
        }
      }
      if (best) pickRef.current.onPickVehicle(best)
      else {
        const [x, z] = frame.fromXY((px - view.tx) / view.k, (py - view.ty) / view.k)
        pickRef.current.onPickPoint(x, z)
      }
    }
    c.addEventListener('wheel', onWheel, { passive: false })
    c.addEventListener('pointerdown', onDown)
    c.addEventListener('pointermove', onMove)
    c.addEventListener('pointerup', onUp)
    c.addEventListener('pointercancel', onUp)
    return () => {
      cancelAnimationFrame(raf)
      c.removeEventListener('wheel', onWheel)
      c.removeEventListener('pointerdown', onDown)
      c.removeEventListener('pointermove', onMove)
      c.removeEventListener('pointerup', onUp)
      c.removeEventListener('pointercancel', onUp)
    }
  }, [getEngine, W, H])

  return (
    <canvas
      ref={canvas}
      className="tour-map2d"
      style={{ width: W, height: H }}
      title="휠로 확대 · 축소, 끌어서 옮기기 · 차량 점을 누르면 그 차량, 빈 곳을 누르면 그 자리로"
      aria-label="2D 부감 지도"
    />
  )
}
