// DSH-524 지도 위 차량 모양 · 번호 표시 규칙. 2D 그리기(render2d)와 Node 시험(check-map-2d)이 같이 쓴다. 런타임 import 없음.
//
// 모양: 위에서 본 OHT — 진행 방향으로 긴 차체 + 앞쪽 주행부 띠(진행 방향을 알 때만). 크기는 화면 px(보이게 하려는 표시 크기, 실제 차량 크기 아님).
// 번호: 'zoom'은 확대했을 때만(맵 정보 화면 기존 동작), 'on'은 늘, 'off'는 고른 차량만.
// 겹친 대수 배지(검정 바탕 흰 숫자)는 전체 관제에서 뺐다 — 맵 정보 화면('zoom')에만 남는다.

/** 차체 길이 · 폭 · 앞쪽 띠 깊이(px). 고른 차량은 SELECTED_SCALE배 */
export const GLYPH = { length: 14, width: 8, front: 4 } as const
export const SELECTED_SCALE = 1.3

/** 꼭짓점 4개를 [x0, y0, x1, y1, …] 로. front 는 진행 방향을 모르면 빈 배열 */
export interface OhtGlyph {
  body: number[]
  front: number[]
  /** 진행 방향을 알고 그렸는지 */
  oriented: boolean
}

/**
 * 화면 점(x, y)과 진행 방향 단위 벡터(hx, hy — 모르면 0, 0)로 차체 · 앞 띠 사각형을 만든다.
 * 진행 방향을 모르면 가로로 놓고 앞 띠를 그리지 않는다(방향을 지어내지 않는다).
 */
export function ohtGlyph(x: number, y: number, hx: number, hy: number, selected = false): OhtGlyph {
  const body = new Array<number>(8)
  const front = new Array<number>(8)
  const oriented = ohtGlyphInto(body, front, x, y, hx, hy, selected)
  return { body, front: oriented ? front : [], oriented }
}

/**
 * DSH-530 ohtGlyph 와 같은 계산을 새 배열 없이 미리 만든 칸(길이 8 이상)에 쓴다 — 지도가 프레임마다 차량 5,000대를 그릴 때
 * 차량마다 배열 두 개를 만들지 않게. 꼭짓점 값은 ohtGlyph 와 같다(ohtGlyph 가 이 함수를 부른다). 진행 방향을 모르면 front 는 쓰지 않고 false.
 */
export function ohtGlyphInto(
  body: number[] | Float64Array,
  front: number[] | Float64Array,
  x: number,
  y: number,
  hx: number,
  hy: number,
  selected = false,
): boolean {
  const k = selected ? SELECTED_SCALE : 1
  const oriented = hx !== 0 || hy !== 0
  const ux = oriented ? hx : 1
  const uy = oriented ? hy : 0
  const nx = -uy
  const ny = ux
  const hl = (GLYPH.length * k) / 2
  const hw = (GLYPH.width * k) / 2
  const rect = (out: number[] | Float64Array, a: number, b: number, w: number) => {
    out[0] = x + ux * b + nx * w
    out[1] = y + uy * b + ny * w
    out[2] = x + ux * b - nx * w
    out[3] = y + uy * b - ny * w
    out[4] = x + ux * a - nx * w
    out[5] = y + uy * a - ny * w
    out[6] = x + ux * a + nx * w
    out[7] = y + uy * a + ny * w
  }
  rect(body, -hl, hl, hw)
  if (oriented) rect(front, hl - GLYPH.front * k, hl, hw)
  return oriented
}

/** 차량 번호를 어떻게 보일지 — 'zoom' 확대했을 때만 · 'on' 늘 · 'off' 고른 차량만 */
export type VehicleIdMode = 'zoom' | 'on' | 'off'
/** 'zoom' 에서 번호를 보이는 축척(1 m 당 px) */
export const ID_LABEL_MIN_PX_PER_M = 20

export function showVehicleId(mode: VehicleIdMode, selected: boolean, pxPerMeter: number): boolean {
  if (selected) return true
  if (mode === 'on') return true
  if (mode === 'off') return false
  return pxPerMeter >= ID_LABEL_MIN_PX_PER_M
}

/** 겹친 대수 배지(숫자)를 보일지 — 전체 관제('on' · 'off')에서는 그리지 않는다(DSH-524 사용자 요청), 맵 정보 화면만 */
export const showStackBadges = (mode: VehicleIdMode) => mode === 'zoom'

/** 3D 이름표 후보: 투영 좌표(NDC, -1~1)와 깊이(NDC z, 작을수록 가까움) */
export interface IdLabelCandidate {
  id: string
  nx: number
  ny: number
  depth: number
}

/** 3D 번호 켬: 화면 안(카메라 앞)에 있는 차량 중 가까운 순으로 최대 max 개(같은 깊이는 ID 순 — 프레임마다 바뀌지 않게) */
export function chooseIdLabels(candidates: readonly IdLabelCandidate[], max: number): IdLabelCandidate[] {
  return candidates
    .filter((c) => c.depth < 1 && Math.abs(c.nx) <= 1 && Math.abs(c.ny) <= 1)
    .sort((a, b) => a.depth - b.depth || a.id.localeCompare(b.id))
    .slice(0, Math.max(0, max))
}
