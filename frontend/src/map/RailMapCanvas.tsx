import { forwardRef, useCallback, useEffect, useImperativeHandle, useLayoutEffect, useRef, useState } from 'react'
import { perfSample, perfSince } from './perfProbe'
import { drawOverlayLayer, drawRailLayer, type DrawStats } from './render2d'
import { hitTest, lodFor, type Lod, type MapScene, type MapSelection } from './scene'
import { resolvePlace, type VehiclePosition } from './position/model'
import { hitVehicles, hoverTarget, layoutVehicles, nextVehicleAt, zoomedPastFit, type VehicleOnScreen } from './position/vehicleLayer'
import type { VehicleIdMode } from './position/vehicleGlyph'
import { MAX_SCALE, fitBounds, mapToScreen, overExtent, panBy, resizeKeepCenter, screenToMap, zoomAt, type Size, type Viewport } from './viewport'

// DSH-514 Canvas 2D 레일 맵. 캔버스 두 장(레일 층 · 위 층)을 겹치고, 바뀐 층만 다음 프레임에 한 번 다시 그린다.
// 축척 · 위치(Viewport)는 React 상태가 아니라 ref에 둬서 끌거나 휠을 굴릴 때 React 렌더가 돌지 않는다.

export interface RailMapCanvasHandle {
  zoomIn(): void
  zoomOut(): void
  fit(): void
  focusBay(bayId: string): void
  /** 차량 위치 바꾸기(재생 프레임마다 requestAnimationFrame 안에서 부른다). React 렌더 없이 위 층을 그 자리에서 다시 그린다 */
  setVehicles(positions: readonly VehiclePosition[]): void
  /**
   * 따라갈 차량(없으면 null). 그릴 때 그 차량의 화면 자리(겹침 펼침 포함)가 가운데 오도록 축척은 그대로 두고 옮긴다.
   * untilUserMove면 사용자가 지도를 끌거나 확대하는 순간 따라가기를 놓는다(전체 관제 상세 보기)
   */
  follow(vehicleId: string | null, options?: { untilUserMove?: boolean }): void
  /** 지금 시점(되돌리기용 — 2D · 3D가 모양이 다르다) */
  saveView(): unknown
  /** saveView로 저장한 시점으로 부드럽게 돌아간다 */
  restoreView(saved: unknown): void
  /**
   * 차량 쪽으로 부드럽게 옮기며 확대한다(빈 영역 가운데로). 움직이는 차량이면 매 프레임 그 차량의 최신 자리로 향해 실시간 갱신과 어긋나지 않는다.
   * 다 옮기면 true, 차량을 못 찾거나 사용자가 지도를 움직여 멈추면 false
   */
  focusVehicle(vehicleId: string, options?: FocusOptions): Promise<boolean>
}

/** focusVehicle 선택(DSH-524) */
export interface FocusOptions {
  /** 3D: 차량까지 카메라 거리(m, 기본 FOCUS_DISTANCE_M). 기기 상세의 지도 확대 보기가 가까이 붙을 때 쓴다. 2D 는 쓰지 않는다 */
  distanceM?: number
}

/** 차량으로 옮길 때 확대 목표(1 m ≈ 40 px — 차량 · 노드 이름이 보이는 정도). 이미 더 가까우면 그대로 */
const FOCUS_PX_PER_M = 40
/** 카메라 이동 시간(ms) — 길거나 화려하지 않게 */
const FOCUS_MS = 450
const RESTORE_MS = 350
/** saveView가 아직 시점이 없을 때 남기는 표시(되돌리면 전체 보기) */
const FIT_VIEW = Symbol('fit-view')
/** 아직 위치가 없는 차량을 기다리는 시간(ms) — 탭을 막 바꿔 첫 위치가 오기 전 */
const FOCUS_WAIT_MS = 1500
const easeOutCubic = (x: number) => 1 - (1 - x) ** 3

export interface ViewInfo {
  lod: Lod
  stats: DrawStats | null
}

interface Props {
  scene: MapScene
  selectedBay: string | null
  selection: MapSelection | null
  onSelect(s: MapSelection | null): void
  onViewChange?(info: ViewInfo): void
  /** 차량 번호 · 겹침 대수 표시(DSH-524). 없으면 확대했을 때만(맵 정보 화면) */
  vehicleIdMode?: VehicleIdMode
  /** 확대한 지도에서 차량에 마우스를 올리면 빛나게 하고 그 차량을 따라 지도를 옮긴다(DSH-524, 전체 관제 2D) */
  hoverFollow?: boolean
  /** 관측 · 추정 · 곡선 위 표시(연한 채움 · 점선 · 흰 테두리). 전체 관제는 끈다(DSH-524 — 상태 색만 다르게) */
  kindMarks?: boolean
}

const ZOOM_STEP = 1.6

function sizeOf(el: HTMLElement): Size {
  return { width: el.clientWidth, height: el.clientHeight }
}

/**
 * 맞추기 · 가운데 계산에 쓰는 빈 영역. 캔버스 위 · 오른쪽을 다른 요소가 덮을 때(맵 정보 화면의 선택한 객체 · 범례 열,
 * 전체 관제의 제목 · 도구 줄) 감싼 요소의 CSS 변수 --map-inset-top · --map-inset-right(px)만큼 뺀 영역을 기준으로 한다.
 * 변수가 없으면 캔버스 전체(top 0).
 */
function freeArea(el: HTMLElement | null, size: Size): Size & { top: number } {
  const read = (name: string, max: number) => {
    const raw = el ? parseFloat(getComputedStyle(el).getPropertyValue(name)) : NaN
    return Number.isFinite(raw) ? Math.min(Math.max(raw, 0), max) : 0
  }
  const right = read('--map-inset-right', size.width * 0.6)
  const top = read('--map-inset-top', size.height * 0.6)
  return { width: Math.max(1, size.width - right), height: Math.max(1, size.height - top), top }
}

/** 빈 영역에 경계를 맞춘다(위 여백만큼 아래로 내림). */
function fitInFree(b: Parameters<typeof fitBounds>[0], area: Size & { top: number }, padding?: number): Viewport {
  const v = fitBounds(b, area, padding)
  return { ...v, top: v.top + area.top / v.scale }
}

/** 캔버스 실제 픽셀을 CSS 크기 × devicePixelRatio로 맞추고, 그리기 단위를 CSS px로 둔다. */
function prepare(canvas: HTMLCanvasElement, size: Size): CanvasRenderingContext2D | null {
  const dpr = window.devicePixelRatio || 1
  const w = Math.max(1, Math.round(size.width * dpr))
  const h = Math.max(1, Math.round(size.height * dpr))
  if (canvas.width !== w || canvas.height !== h) {
    canvas.width = w
    canvas.height = h
  }
  const ctx = canvas.getContext('2d')
  ctx?.setTransform(dpr, 0, 0, dpr, 0, 0)
  return ctx
}

const RailMapCanvas = forwardRef<RailMapCanvasHandle, Props>(function RailMapCanvas(
  { scene, selectedBay, selection, onSelect, onViewChange, vehicleIdMode = 'zoom', hoverFollow = false, kindMarks = true },
  ref,
) {
  const wrapRef = useRef<HTMLDivElement>(null)
  const railRef = useRef<HTMLCanvasElement>(null)
  const overlayRef = useRef<HTMLCanvasElement>(null)
  const view = useRef<Viewport | null>(null)
  const size = useRef<Size>({ width: 0, height: 0 })
  const dirty = useRef({ rail: true, overlay: true })
  const frame = useRef(0)
  // 그리기(requestAnimationFrame)는 최신 props를 ref로 읽는다. 렌더 중이 아니라 커밋 뒤에 갱신하고, 이 effect가 아래 effect들보다 먼저 돈다.
  const props = useRef({ scene, selectedBay, selection, onViewChange, vehicleIdMode, hoverFollow, kindMarks })
  useLayoutEffect(() => {
    props.current = { scene, selectedBay, selection, onViewChange, vehicleIdMode, hoverFollow, kindMarks }
  })
  const vehicles = useRef<readonly VehiclePosition[]>([])
  /** 마지막으로 그린 차량 배치(클릭 판정에 그대로 쓴다) */
  const vehicleLayout = useRef<VehicleOnScreen[]>([])
  const followId = useRef<string | null>(null)
  const followDepth = useRef(0)
  /** 새 위치가 들어와 이번 그리기에서 따라갈 차량을 가운데로 맞출 차례인지(끌기 · 휠로 옮긴 화면은 되돌리지 않는다) */
  const followPending = useRef(false)
  /** 사용자가 지도를 움직이면 따라가기를 놓는지 */
  const followUntilUserMove = useRef(false)
  /** 진행 중인 카메라 이동(새 이동 · 사용자 조작이면 멈춘다) */
  const anim = useRef<{ raf: number; done(ok: boolean): void } | null>(null)
  /**
   * 진행 중인 차량 이동 요청과 정리 횟수. 개발 모드 StrictMode가 새 지도의 effect를 정리했다 다시 돌리면(정리에서 이동이 멈춤)
   * 다시 돌 때 이어서 한다(3D RailMap3D의 pendingFocus와 같은 목적) — 요청한 쪽은 멈췄다 이어진 것을 몰라도 된다
   */
  const pendingFocus = useRef<{ id: string; resolve(ok: boolean): void } | null>(null)
  const cleanups = useRef(0)
  const [dragging, setDragging] = useState(false)
  /**
   * 마우스를 올린 차량(DSH-524): 빛나게 그리고, 새 위치가 올 때마다 지도를 옮겨 그 차량을 처음 올린 화면 자리(ax, ay)에 붙잡아 둔다
   * — 차량이 마우스 밑에 머물러 따라가기가 이어진다. 마우스가 벗어나거나 끌기 · 지도 밖이면 놓고, 누르면(클릭) 그 차량을 고른다
   */
  const hover = useRef<{ id: string; ax: number; ay: number } | null>(null)
  /** 누를 때 따라가던 차량(클릭이면 그 차량을 고른다 — 가운데로 옮겨져 마우스 밑에 없어도) */
  const hoverAtDown = useRef<string | null>(null)

  // 화면 정보(축척 · LOD · 그리기 시간)는 끌기 · 휠 프레임마다 보내면 화면 전체가 다시 렌더된다.
  // LOD가 바뀔 때는 바로, 그 밖에는 200ms에 한 번(마지막 값) 보낸다.
  const lastLod = useRef<Lod | null>(null)
  const pendingInfo = useRef<ViewInfo | null>(null)
  const infoTimer = useRef(0)
  const reportView = useCallback((lod: Lod, stats: DrawStats | null) => {
    const info = { lod, stats }
    const prev = lastLod.current
    const lodChanged = !prev || prev.equipment !== lod.equipment || prev.nodes !== lod.nodes || prev.ports !== lod.ports || prev.labels !== lod.labels
    lastLod.current = lod
    if (lodChanged) {
      window.clearTimeout(infoTimer.current)
      infoTimer.current = 0
      props.current.onViewChange?.(info)
      return
    }
    pendingInfo.current = info
    if (!infoTimer.current) {
      infoTimer.current = window.setTimeout(() => {
        infoTimer.current = 0
        if (pendingInfo.current) props.current.onViewChange?.(pendingInfo.current)
        pendingInfo.current = null
      }, 200)
    }
  }, [])

  const draw = useCallback(function drawFrame(): void {
    frame.current = 0
    const v = view.current
    const p = props.current
    if (!v || size.current.width === 0) return
    let stats: DrawStats | null = null
    if (dirty.current.rail && railRef.current) {
      const ctx = prepare(railRef.current, size.current)
      if (ctx) stats = drawRailLayer(ctx, p.scene, v, size.current, { selectedBay: p.selectedBay })
    }
    if ((dirty.current.overlay || dirty.current.rail) && overlayRef.current) {
      const ctx = prepare(overlayRef.current, size.current)
      if (ctx) {
        const o0 = performance.now()
        vehicleLayout.current = layoutVehicles(p.scene.index, v, size.current, vehicles.current)
        // 따라가기: 그려질 자리(겹침 펼침 포함)를 가운데로 — 클릭하면 가운데 차량이 정확히 그 차량. 옮기면 레일 층도 이번 프레임에 다시 그린다.
        // 화면 밖이라 배치에 없으면 레일 위 자리로 먼저 옮긴다(다음 반복에서 펼친 자리로 맞춤, 최대 3번)
        // 마우스를 올린 차량: 처음 올린 화면 자리에 붙잡아 둔다. 화면에서 사라지면 놓는다
        const h = hover.current
        if (h) {
          const o = vehicleLayout.current.find((x) => x.position.vehicleId === h.id)
          if (!o) hover.current = null
          else if (followDepth.current < 3 && (Math.abs(h.ax - o.x) > 0.5 || Math.abs(h.ay - o.y) > 0.5)) {
            view.current = panBy(v, h.ax - o.x, h.ay - o.y)
            dirty.current.rail = true
            followDepth.current++
            drawFrame()
            followDepth.current--
            return
          }
        }
        const target = followId.current
        if (target && followPending.current && followDepth.current < 3) {
          let fx: number | undefined
          let fy: number | undefined
          const f = vehicleLayout.current.find((o) => o.position.vehicleId === target)
          if (f) {
            fx = f.x
            fy = f.y
          } else {
            const pos = vehicles.current.find((q) => q.vehicleId === target)
            const pt = pos && resolvePlace(p.scene.index, pos.place)
            if (pt) [fx, fy] = mapToScreen(v, pt.x, pt.y)
          }
          if (fx !== undefined && fy !== undefined) {
            const free = freeArea(wrapRef.current, size.current)
            const dx = free.width / 2 - fx
            const dy = free.top + free.height / 2 - fy
            if (Math.abs(dx) > 0.5 || Math.abs(dy) > 0.5) {
              view.current = panBy(v, dx, dy)
              dirty.current.rail = true
              followDepth.current++
              drawFrame()
              followDepth.current--
              return
            }
          }
        }
        // 가운데 맞추기는 이번 위치에 대해 끝났다(재귀 안쪽에서 끝나도 지운다)
        followPending.current = false
        drawOverlayLayer(ctx, p.scene, v, size.current, p.selection, vehicleLayout.current, p.vehicleIdMode, hover.current?.id ?? null, p.kindMarks)
        perfSample('overlay', performance.now() - o0)
        perfSince('seek', 'seek-to-draw')
      }
    }
    if (dirty.current.rail) reportView(lodFor(v), stats)
    dirty.current = { rail: false, overlay: false }
  },[reportView])

  const schedule = useCallback(
    (layer: 'rail' | 'overlay') => {
      dirty.current[layer] = true
      if (!frame.current) frame.current = requestAnimationFrame(draw)
    },
    [draw],
  )

  const setView = useCallback(
    (v: Viewport) => {
      view.current = v
      schedule('rail')
    },
    [schedule],
  )

  const fit = useCallback(() => {
    const b = props.current.scene.extent
    if (b && size.current.width > 0) setView(fitInFree(b, freeArea(wrapRef.current, size.current)))
  }, [setView])

  const stopAnim = useCallback((ok: boolean) => {
    const a = anim.current
    if (!a) return
    anim.current = null
    cancelAnimationFrame(a.raf)
    a.done(ok)
  }, [])

  /** 사용자가 지도를 끌거나 확대함: 카메라 이동을 멈추고, 상세 보기의 따라가기는 놓는다 */
  const userMoved = useCallback(() => {
    stopAnim(false)
    if (followUntilUserMove.current) {
      followId.current = null
      followPending.current = false
      followUntilUserMove.current = false
    }
    // 마우스를 올린 차량 따라가기도 놓는다(빛도 끈다)
    if (hover.current) {
      hover.current = null
      if (overlayRef.current) overlayRef.current.style.cursor = ''
      dirty.current.overlay = true
    }
  }, [stopAnim])

  /** 카메라 이동 한 번: step(e: 0..1, 진행 시각)이 그 프레임의 시점을 돌려준다(null이면 기다림, false면 포기) */
  const animate = useCallback(
    (duration: number, step: (e: number) => Viewport | null | false): Promise<boolean> => {
      stopAnim(false)
      return new Promise<boolean>((resolve) => {
        let t0 = 0
        let waitUntil = 0
        const a = { raf: 0, done: resolve }
        const tick = (now: number) => {
          if (anim.current !== a) return
          // 첫 프레임부터 잰다(프레임이 늦게 오면 그 사이를 기다린 시간으로 치지 않는다)
          if (waitUntil === 0) {
            t0 = now
            waitUntil = now + FOCUS_WAIT_MS
          }
          const x = duration > 0 ? Math.min(1, (now - t0) / duration) : 1
          const v = step(easeOutCubic(x))
          if (v === false || (v === null && now > waitUntil)) {
            anim.current = null
            resolve(false)
            return
          }
          if (v === null) {
            t0 = now // 위치가 오면 그때부터 시간을 잰다
          } else {
            setView(v)
            if (x >= 1) {
              anim.current = null
              resolve(true)
              return
            }
          }
          a.raf = requestAnimationFrame(tick)
        }
        anim.current = a
        a.raf = requestAnimationFrame(tick)
      })
    },
    [setView, stopAnim],
  )

  /** 차량 쪽으로 부드럽게 옮기며 확대(빈 영역 가운데로) */
  const moveToVehicle = useCallback(
    (vehicleId: string) => {
      /** 출발 시점 — 탭 전환으로 지도를 막 만들어 크기 · 시점이 아직 없으면 생길 때까지 기다렸다 정한다(3D와 같이 새 지도도 차량으로 옮겨 감) */
      let start: { from: Viewport; ax: number; ay: number; s1: number } | null = null
      return animate(FOCUS_MS, (e) => {
        if (!start) {
          const from = view.current
          if (!from || size.current.width === 0) return null
          const free0 = freeArea(wrapRef.current, size.current)
          const [ax, ay] = screenToMap(from, free0.width / 2, free0.top + free0.height / 2)
          start = { from, ax, ay, s1: Math.min(MAX_SCALE, Math.max(from.scale, FOCUS_PX_PER_M / 1000)) }
        }
        const { from, ax, ay, s1 } = start
        // 매 프레임 그 차량의 최신 자리로(움직이는 중이어도 끝에 정확히 그 차량). 빈 영역도 매번 읽는다 —
        // 같은 렌더의 상세 패널이 오른쪽 여백을 막 정했을 수 있다
        const pos = vehicles.current.find((q) => q.vehicleId === vehicleId)
        const pt = pos && resolvePlace(props.current.scene.index, pos.place)
        if (!pt) return null
        const free = freeArea(wrapRef.current, size.current)
        const fx = free.width / 2
        const fy = free.top + free.height / 2
        const s = from.scale * (s1 / from.scale) ** e
        const mx = ax + (pt.x - ax) * e
        const my = ay + (pt.y - ay) * e
        return { scale: s, left: mx - fx / s, top: my + fy / s }
      })
    },
    [animate],
  )

  const runFocus = useCallback(
    (req: { id: string; resolve(ok: boolean): void }) => {
      const gen = cleanups.current
      void moveToVehicle(req.id).then((ok) => {
        // 정리로 멈춘 것이면(정리 횟수가 바뀜) 다시 돌 때 이어서 하므로 여기서 끝내지 않는다
        if (pendingFocus.current !== req || cleanups.current !== gen) return
        pendingFocus.current = null
        req.resolve(ok)
      })
    },
    [moveToVehicle],
  )

  useImperativeHandle(
    ref,
    () => ({
      zoomIn: () => {
        const free = freeArea(wrapRef.current, size.current)
        if (view.current) setView(zoomAt(view.current, free.width / 2, free.top + free.height / 2, ZOOM_STEP))
      },
      zoomOut: () => {
        const free = freeArea(wrapRef.current, size.current)
        if (view.current) setView(zoomAt(view.current, free.width / 2, free.top + free.height / 2, 1 / ZOOM_STEP))
      },
      fit,
      focusBay: (bayId: string) => {
        const b = props.current.scene.index.bayById.get(bayId)?.bounds
        if (b && size.current.width > 0) setView(fitInFree(b, freeArea(wrapRef.current, size.current), 48))
      },
      setVehicles: (positions: readonly VehiclePosition[]) => {
        vehicles.current = positions
        followPending.current = followId.current !== null
        // 재생 루프가 이미 프레임 안에서 부르므로 다음 프레임을 기다리지 않고 바로 그린다(탐색 → 화면 갱신 한 프레임 단축)
        dirty.current.overlay = true
        draw()
      },
      follow: (vehicleId: string | null, options?: { untilUserMove?: boolean }) => {
        // 다른 따라가기(검색 · 상세에서 돌아옴 · 전체 보기)가 오면 마우스 따라가기 빛은 끈다
        if (hover.current && hover.current.id !== vehicleId) {
          hover.current = null
          if (overlayRef.current) overlayRef.current.style.cursor = ''
          dirty.current.overlay = true
        }
        followId.current = vehicleId
        followPending.current = vehicleId !== null
        followUntilUserMove.current = vehicleId !== null && !!options?.untilUserMove
      },
      // 탭 전환으로 지도를 막 만든 직후라 아직 시점이 없으면, 이 지도의 처음 시점(전체 보기)으로 되돌아오도록 표시만 남긴다
      saveView: () => (view.current ? { ...view.current } : FIT_VIEW),
      restoreView: (saved: unknown) => {
        // 지도를 막 만들어 차량 이동이 시점을 기다리는 중에 닫아도, 닫은 뒤 차량으로 옮겨 가지 않게 먼저 멈춘다
        pendingFocus.current?.resolve(false)
        pendingFocus.current = null
        stopAnim(false)
        const extent = props.current.scene.extent
        const to = saved === FIT_VIEW ? (extent && size.current.width > 0 ? fitInFree(extent, freeArea(wrapRef.current, size.current)) : null) : (saved as Viewport | null)
        const from = view.current
        if (!to || !from || size.current.width === 0) return
        // 캔버스 가운데의 맵 좌표와 축척(로그 비율)을 섞어 옮긴다. 끝은 저장한 시점 그대로
        const cx = size.current.width / 2
        const cy = size.current.height / 2
        const [ax, ay] = screenToMap(from, cx, cy)
        const [bx, by] = screenToMap(to, cx, cy)
        void animate(RESTORE_MS, (e) => {
          if (e >= 1) return to
          const s = from.scale * (to.scale / from.scale) ** e
          const mx = ax + (bx - ax) * e
          const my = ay + (by - ay) * e
          return { scale: s, left: mx - cx / s, top: my + cy / s }
        })
      },
      focusVehicle: (vehicleId: string) =>
        new Promise<boolean>((resolve) => {
          pendingFocus.current?.resolve(false) // 앞 요청은 새 요청으로 바뀜
          const req = { id: vehicleId, resolve }
          pendingFocus.current = req
          runFocus(req)
        }),
    }),
    [fit, setView, draw, animate, runFocus, stopAnim],
  )

  // 맵이 바뀌면 전체 보기
  useEffect(() => {
    view.current = null
    if (size.current.width > 0) fit()
  }, [scene, fit])

  useEffect(() => schedule('rail'), [selectedBay, schedule])
  useEffect(() => schedule('overlay'), [selection, vehicleIdMode, kindMarks, schedule])

  // 크기 변경: 가운데와 축척을 유지(처음엔 전체 보기)
  useEffect(() => {
    const el = wrapRef.current
    if (!el) return
    const ro = new ResizeObserver(() => {
      const next = sizeOf(el)
      if (next.width === size.current.width && next.height === size.current.height) return
      const prev = size.current
      size.current = next
      if (!view.current || prev.width === 0) fit()
      else setView(resizeKeepCenter(view.current, prev, next))
    })
    ro.observe(el)
    // 정리 뒤 다시 돌면(개발 모드 StrictMode) 멈춘 차량 이동을 이어서 한다
    if (pendingFocus.current) runFocus(pendingFocus.current)
    return () => {
      ro.disconnect()
      cleanups.current++
      stopAnim(false)
      if (frame.current) cancelAnimationFrame(frame.current)
      frame.current = 0
      window.clearTimeout(infoTimer.current)
      infoTimer.current = 0
    }
  }, [fit, setView, stopAnim, runFocus])

  // 개발 서버 전용: 브라우저 확인 스크립트가 차량 화면 자리 · 시점을 읽는다(3D의 __map3d와 같은 용도, 운영 빌드에서 빠짐)
  useEffect(() => {
    if (!import.meta.env.DEV) return
    const g = globalThis as { __map2d?: unknown }
    g.__map2d = {
      view: () => (view.current ? { ...view.current } : null),
      project: (id: string) => {
        const o = vehicleLayout.current.find((x) => x.position.vehicleId === id)
        const r = overlayRef.current?.getBoundingClientRect()
        return o && r ? { x: r.left + o.x, y: r.top + o.y } : null
      },
      ids: () => vehicleLayout.current.map((x) => x.position.vehicleId),
    }
    return () => {
      delete g.__map2d
    }
  }, [])

  // devicePixelRatio가 바뀌면(다른 모니터로 옮김 · 브라우저 확대) 선명하게 다시 그린다
  useEffect(() => {
    let mq: MediaQueryList | null = null
    const watch = () => {
      mq?.removeEventListener('change', onChange)
      mq = window.matchMedia(`(resolution: ${window.devicePixelRatio}dppx)`)
      mq.addEventListener('change', onChange)
    }
    const onChange = () => {
      schedule('rail')
      watch()
    }
    watch()
    return () => mq?.removeEventListener('change', onChange)
  }, [schedule])

  // 휠 확대(passive가 아니어야 페이지 스크롤을 막을 수 있다)
  useEffect(() => {
    const el = overlayRef.current
    if (!el) return
    const onWheel = (e: WheelEvent) => {
      if (!view.current) return
      const r = el.getBoundingClientRect()
      // 레일 맵 밖(빈 바탕)에서 굴리면 확대하지 않고 페이지를 스크롤한다
      if (!overExtent(screenToMap(view.current, e.clientX - r.left, e.clientY - r.top), props.current.scene.extent)) return
      e.preventDefault()
      // deltaMode 0 = px, 1 = 줄, 2 = 페이지
      const perUnit = e.deltaMode === 2 ? 1.2 : e.deltaMode === 1 ? 0.05 : 0.0015
      const factor = Math.exp(-e.deltaY * perUnit)
      userMoved()
      setView(zoomAt(view.current!, e.clientX - r.left, e.clientY - r.top, factor))
    }
    el.addEventListener('wheel', onWheel, { passive: false })
    return () => el.removeEventListener('wheel', onWheel)
  }, [setView, userMoved])

  // 끌기 · 클릭 · 두 손가락 확대
  const pointers = useRef(new Map<number, { x: number; y: number }>())
  /** 한 손가락 끌기: 누른 곳 · 그때의 뷰 · 끌기 시작 여부(3px 넘으면). 이동은 누른 곳 기준 전체 거리로 해 커서와 어긋나지 않는다 */
  const drag = useRef<{ start: { x: number; y: number }; view: Viewport; panning: boolean } | null>(null)
  /** 두 손가락이 한 번이라도 닿았으면 모두 뗄 때까지 클릭으로 보지 않는다 */
  const multi = useRef(false)
  const pinch = useRef(0)

  function local(e: React.PointerEvent) {
    const r = e.currentTarget.getBoundingClientRect()
    return { x: e.clientX - r.left, y: e.clientY - r.top }
  }

  /** 마우스를 올린 차량을 바꾸거나 놓는다(DSH-524). 올리면 다른 따라가기(검색 등)는 놓는다 */
  function setHover(next: { id: string; ax: number; ay: number } | null) {
    const prevId = hover.current?.id ?? null
    hover.current = next
    if (overlayRef.current) overlayRef.current.style.cursor = next ? 'pointer' : ''
    if (next && followId.current) {
      stopAnim(false)
      followId.current = null
      followPending.current = false
      followUntilUserMove.current = false
    }
    if ((next?.id ?? null) !== prevId) schedule('overlay')
  }

  /** 버튼을 누르지 않은 마우스 이동: 전체 보기보다 확대했을 때 차량 위면 그 차량을 빛나게 하고 마우스 밑에 붙잡아 따라간다 */
  function hoverAt(p: { x: number; y: number }) {
    const v = view.current
    const extent = props.current.scene.extent
    if (!props.current.hoverFollow || !v || !extent || size.current.width === 0) return setHover(null)
    const fitScale = fitInFree(extent, freeArea(wrapRef.current, size.current)).scale
    const cur = hover.current?.id ?? null
    const id = hoverTarget(vehicleLayout.current, p.x, p.y, zoomedPastFit(v.scale, fitScale), cur)
    if (id === cur) return
    const o = id ? vehicleLayout.current.find((x) => x.position.vehicleId === id) : undefined
    setHover(o ? { id: o.position.vehicleId, ax: o.x, ay: o.y } : null)
  }

  function onPointerDown(e: React.PointerEvent<HTMLCanvasElement>) {
    if (e.pointerType === 'mouse' && e.button !== 0) return // 왼쪽 버튼만(오른쪽은 브라우저 메뉴)
    hoverAtDown.current = hover.current?.id ?? null
    e.currentTarget.setPointerCapture(e.pointerId)
    const p = local(e)
    pointers.current.set(e.pointerId, p)
    if (pointers.current.size === 1 && view.current) {
      drag.current = { start: p, view: view.current, panning: false }
    } else if (pointers.current.size === 2) {
      multi.current = true
      drag.current = null
      const [a, b] = [...pointers.current.values()]
      pinch.current = Math.hypot(a.x - b.x, a.y - b.y)
    }
    setDragging(true)
  }

  function onPointerMove(e: React.PointerEvent<HTMLCanvasElement>) {
    const prev = pointers.current.get(e.pointerId)
    if (!prev && e.pointerType === 'mouse' && pointers.current.size === 0) return hoverAt(local(e))
    if (!prev || !view.current) return
    const cur = local(e)
    pointers.current.set(e.pointerId, cur)
    if (pointers.current.size === 2) {
      const [a, b] = [...pointers.current.values()]
      const d = Math.hypot(a.x - b.x, a.y - b.y)
      if (pinch.current > 0) {
        userMoved()
        setView(zoomAt(view.current!, (a.x + b.x) / 2, (a.y + b.y) / 2, d / pinch.current))
      }
      pinch.current = d
      return
    }
    const g = drag.current
    if (!g || multi.current) return
    const dx = cur.x - g.start.x
    const dy = cur.y - g.start.y
    if (!g.panning && Math.abs(dx) + Math.abs(dy) > 3) {
      g.panning = true
      userMoved()
    }
    if (g.panning) setView(panBy(g.view, dx, dy))
  }

  function release(e: React.PointerEvent<HTMLCanvasElement>, cancelled: boolean) {
    if (!pointers.current.has(e.pointerId)) return
    const g = drag.current
    const wasClick = !cancelled && !multi.current && pointers.current.size === 1 && g !== null && !g.panning
    // 마우스로 따라가던 차량이 있었으면 클릭은 그 차량(가운데로 옮겨져 마우스 밑에 없어도). 끌기였으면 버린다
    const followed = hoverAtDown.current
    hoverAtDown.current = null
    pointers.current.delete(e.pointerId)
    if (pointers.current.size < 2) pinch.current = 0
    if (pointers.current.size === 0) {
      setDragging(false)
      drag.current = null
      multi.current = false
    }
    if (wasClick && view.current) {
      const p = local(e)
      // 차량이 맵 객체보다 위에 그려지므로 먼저 본다. 겹친 차량은 같은 곳을 다시 누를 때마다 다음 차량
      const sel = props.current.selection
      if (followed) return onSelect({ kind: 'vehicle', id: followed })
      const vehicle = nextVehicleAt(hitVehicles(vehicleLayout.current, p.x, p.y), sel?.kind === 'vehicle' ? sel.id : null)
      onSelect(vehicle ? { kind: 'vehicle', id: vehicle } : hitTest(props.current.scene, view.current, p.x, p.y))
    }
  }

  return (
    <div ref={wrapRef} className={`rail-canvas ${dragging ? 'dragging' : ''}`}>
      <canvas ref={railRef} aria-hidden="true" />
      <canvas
        ref={overlayRef}
        role="img"
        aria-label="레일 맵. 휠 또는 버튼으로 확대 · 축소, 끌어서 이동, 눌러서 차량 · 노드 · 링크 선택"
        onPointerDown={onPointerDown}
        onPointerMove={onPointerMove}
        onPointerUp={(e) => release(e, false)}
        onPointerCancel={(e) => release(e, true)}
        onPointerLeave={() => setHover(null)}
      />
    </div>
  )
})

export default RailMapCanvas
