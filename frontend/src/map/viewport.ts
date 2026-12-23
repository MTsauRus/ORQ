// 맵 좌표(mm) ↔ 화면 좌표(CSS px) 변환(DSH-514). 렌더러 · 클릭 판정 · 차량 표시가 모두 이것만 쓴다.
// 축척은 X · Y가 같아(등방) 레일 비율이 바뀌지 않는다. 맵 Y는 위쪽이 +(도면 좌표 관례)라 화면에서 뒤집는다.
// 런타임 import 없음(scripts/check-map-2d.ts가 Node로 실행).
import type { MapBounds } from './model.ts'

/** 화면 왼쪽 위 모서리가 가리키는 맵 좌표와 축척(px / mm). */
export interface Viewport {
  left: number
  top: number
  scale: number
}

export interface Size {
  width: number
  height: number
}

/** 축척 한계(px / mm). 최소는 맵 전체가 아주 작게, 최대는 1m가 2,000px. */
export const MIN_SCALE = 1e-5
export const MAX_SCALE = 2

const clampScale = (s: number) => Math.min(MAX_SCALE, Math.max(MIN_SCALE, s))

export function mapToScreen(v: Viewport, x: number, y: number): [number, number] {
  return [(x - v.left) * v.scale, (v.top - y) * v.scale]
}

export function screenToMap(v: Viewport, sx: number, sy: number): [number, number] {
  return [v.left + sx / v.scale, v.top - sy / v.scale]
}

/** 지금 화면에 보이는 맵 범위. */
export function visibleBounds(v: Viewport, size: Size): MapBounds {
  return { minX: v.left, maxX: v.left + size.width / v.scale, minY: v.top - size.height / v.scale, maxY: v.top }
}

/** 경계를 화면 가운데에 비율 그대로 맞춘다. padding은 CSS px. 경계가 점이면 1m 범위로 본다. */
export function fitBounds(b: MapBounds, size: Size, padding = 24): Viewport {
  const w = Math.max(b.maxX - b.minX, 1000)
  const h = Math.max(b.maxY - b.minY, 1000)
  const availW = Math.max(size.width - padding * 2, 1)
  const availH = Math.max(size.height - padding * 2, 1)
  const scale = clampScale(Math.min(availW / w, availH / h))
  const cx = (b.minX + b.maxX) / 2
  const cy = (b.minY + b.maxY) / 2
  return { scale, left: cx - size.width / 2 / scale, top: cy + size.height / 2 / scale }
}

/** 화면 점(sx, sy) 아래의 맵 좌표를 그대로 둔 채 확대 · 축소. */
export function zoomAt(v: Viewport, sx: number, sy: number, factor: number): Viewport {
  const [mx, my] = screenToMap(v, sx, sy)
  const scale = clampScale(v.scale * factor)
  return { scale, left: mx - sx / scale, top: my + sy / scale }
}

/** 화면에서 (dx, dy) px 끌었을 때. 내용이 손가락을 따라 움직인다. */
export function panBy(v: Viewport, dx: number, dy: number): Viewport {
  return { scale: v.scale, left: v.left - dx / v.scale, top: v.top + dy / v.scale }
}

/** 화면 크기가 바뀌어도 가운데 맵 좌표와 축척을 유지한다. */
export function resizeKeepCenter(v: Viewport, from: Size, to: Size): Viewport {
  const [cx, cy] = screenToMap(v, from.width / 2, from.height / 2)
  return { scale: v.scale, left: cx - to.width / 2 / v.scale, top: cy + to.height / 2 / v.scale }
}

/** 화면 표시용 축척: 1m가 몇 px인지. */
export const pxPerMeter = (v: Viewport) => v.scale * 1000

/** 맵 좌표(mm)가 레일 맵 범위 안인가(가장자리 여유 3%). 범위를 모르면 안으로 본다 */
export function overExtent([x, y]: readonly [number, number], ext: { minX: number; maxX: number; minY: number; maxY: number } | null): boolean {
  if (!ext) return true
  const mx = (ext.maxX - ext.minX) * 0.03
  const my = (ext.maxY - ext.minY) * 0.03
  return x >= ext.minX - mx && x <= ext.maxX + mx && y >= ext.minY - my && y <= ext.maxY + my
}
