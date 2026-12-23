// DSH-514 P2 OHT 3D 모델 — 부품 ID · 상태 · 모식도 치수 계약. three.js · DOM에 기대지 않는 순수 모듈(Node 검사 스크립트가 쓴다).
//
// - 부품 ID 6개가 3D 모델 · 부품 목록 · (나중의) 부품 상태 API를 잇는 유일한 식별자다. 모식도를 실제 GLB/GLTF로 바꿔도 이 ID는 그대로 쓴다
//   (모델 쪽은 객체 userData.partId 또는 이름 `oht-part-<id>`로 표시 — partIdOf).
// - 실제 OHT 자산이 없어 three.js 기본 도형으로 만든 **개념 모식도**다. 형상 · 치수 · 부품 위치는 실제 장비가 아니다(OHT_MODEL_META).
// - 부품 상태 근거(부품 식별 · 판정 규칙)가 아직 없어 기본은 모두 unknown. 임의의 정상 · 주의 · 이상을 만들지 않는다.

export const OHT_PART_IDS = ['drive', 'hoist', 'gripper', 'sensor', 'comm', 'control'] as const
export type OhtPartId = (typeof OHT_PART_IDS)[number]

export interface OhtPartDef {
  id: OhtPartId
  /** 화면 이름(잠정 분류 — 협의서 v0.1, 실제 부품 분류 확정 전) */
  name: string
}

export const OHT_PARTS: readonly OhtPartDef[] = [
  { id: 'drive', name: '주행부' },
  { id: 'hoist', name: '승강부' },
  { id: 'gripper', name: '그리퍼' },
  { id: 'sensor', name: '센서' },
  { id: 'comm', name: '통신' },
  { id: 'control', name: '제어부' },
]

export const isOhtPartId = (v: unknown): v is OhtPartId => typeof v === 'string' && (OHT_PART_IDS as readonly string[]).includes(v)

/** 부품 상태. 상세 패널 부품 목록(VehiclePartsStatus의 PartTone)과 같은 네 값 */
export type OhtPartTone = 'ok' | 'warn' | 'error' | 'unknown'
export type OhtPartStatuses = Record<OhtPartId, OhtPartTone>

/** 상태 색 · 이름. 색은 화면 토큰(index.css --ok · --warn · --danger · --muted)에 맞춘다. 색만으로 구분하지 않도록 이름을 같이 둔다 */
export const OHT_PART_TONE_STYLE: Record<OhtPartTone, { color: string; label: string }> = {
  ok: { color: '#3f7f6c', label: '정상' },
  warn: { color: '#b5832f', label: '주의' },
  error: { color: '#c45656', label: '이상' },
  // 근거가 없는 부품을 정상(초록)으로 칠하지 않는다
  unknown: { color: '#a3acba', label: '확인 불가' },
}

/** 선택 강조색(화면 --accent). 이상(빨강) · 주의(주황)와 헷갈리지 않게 파랑 */
export const OHT_SELECTION_COLOR = '#3f6fe0'

/** 지금 쓰는 기본 상태 — 부품 상태 API가 없으므로 모두 확인 불가 */
export function unknownPartStatuses(): OhtPartStatuses {
  return Object.fromEntries(OHT_PART_IDS.map((id) => [id, 'unknown'])) as OhtPartStatuses
}

/** 외부에서 받은 상태(일부 · 모르는 값 포함)를 6개 모두 채운 상태로. 모르는 부품 · 값은 무시하고 확인 불가로 둔다 */
export function normalizePartStatuses(input: Partial<Record<string, unknown>> | null | undefined): OhtPartStatuses {
  const out = unknownPartStatuses()
  if (!input) return out
  for (const id of OHT_PART_IDS) {
    const v = input[id]
    if (v === 'ok' || v === 'warn' || v === 'error' || v === 'unknown') out[id] = v
  }
  return out
}

/** 화면에 늘 같이 보일 모델 설명 */
export const OHT_MODEL_META = {
  kind: 'concept-schematic',
  source: 'three.js 기본 도형(외부 자산 없음)',
  disclaimer: '부품 분류 이해를 위한 개념 모식도이며, 실제 장비의 형상·치수·부품 위치와 다를 수 있습니다.',
} as const

/** 3D 객체 → 부품 ID 표시 규칙(GLB/GLTF로 바꿀 때도 같은 규칙). userData.partId가 먼저, 없으면 이름 `oht-part-<id>` */
export const OHT_PART_NAME_PREFIX = 'oht-part-'

export function partIdOf(o: { name?: string; userData?: Record<string, unknown> }): OhtPartId | null {
  const fromData = o.userData?.partId
  if (isOhtPartId(fromData)) return fromData
  const name = o.name ?? ''
  if (name.startsWith(OHT_PART_NAME_PREFIX)) {
    const id = name.slice(OHT_PART_NAME_PREFIX.length)
    if (isOhtPartId(id)) return id
  }
  return null
}

// ---- 도형(모식도 · 몸체 공통, m) ----
// 레일은 맨 위, 그 아래 주행부 → 승강부 → 그리퍼 순(천장 반송 차량의 일반적인 위아래 배치만 따름). 실제 장비 치수가 아니다.

export type Prim =
  | { shape: 'box'; size: [number, number, number]; at: [number, number, number] }
  | { shape: 'cylinder'; radius: number; length: number; axis: 'x' | 'y' | 'z'; at: [number, number, number] }
  | { shape: 'sphere'; radius: number; at: [number, number, number] }

// ---- DSH-524 OHT 몸체: 3D 지도와 기기 상세가 같이 쓰는 모양(m) ----
// 3D 지도는 이 상자들을 한 지오메트리로 합쳐(꼭짓점 밝기 shade × 상태 색) 차량마다 그리고, 기기 상세는 같은 상자를 부품별로 나눠 그린다
// — 지도에서 확대한 차량과 상세 모델이 같은 모양이다. 앞 띠(진행 방향 +X)는 상세에서 센서 부품.

/** 몸체 크기(m) — 앞뒤 · 높이 · 좌우. 아래 상자들이 이 안에 들어간다(지도 위 차량 크기) */
export const OHT_BODY = { length: 1.4, height: 0.7, width: 0.8 } as const

export interface OhtBodyBox {
  part: Extract<OhtPartId, 'drive' | 'sensor' | 'hoist' | 'gripper'>
  size: [number, number, number]
  at: [number, number, number]
  /** 지도에서 상태 색에 곱하는 밝기(부분마다 명암) */
  shade: number
}

const { length: BL, height: BH, width: BW } = OHT_BODY
export const OHT_BODY_BOXES: readonly OhtBodyBox[] = [
  // 주행부(레일에 걸림). 앞 띠보다 조금 짧고 낮게 — 겹친 앞면 · 윗면이 같은 면이 되어 깜박이지 않게
  { part: 'drive', size: [BL * 0.98, BH * 0.28, BW * 0.75], at: [0, BH * 0.35, 0], shade: 0.85 },
  { part: 'sensor', size: [BL * 0.14, BH * 0.3, BW * 0.78], at: [BL * 0.43, BH * 0.35, 0], shade: 0.5 }, // 앞 띠(진행 방향, 어둡게)
  { part: 'hoist', size: [BL * 0.72, BH * 0.6, BW], at: [0, -BH * 0.1, 0], shade: 1 }, // 승강부 몸체
  { part: 'gripper', size: [BL * 0.5, BH * 0.08, BW * 0.75], at: [0, -BH * 0.46, 0], shade: 0.7 }, // 그리퍼 판
]

// ---- 기기 상세 모식도(m, 몸체는 위 OHT_BODY_BOXES 그대로) ----
// 좌표: +Y 위, +X 차량 앞(진행 방향), +Z 오른쪽. 상세에서만: 그리퍼를 승강 줄에 매달아 조금 내려 그린다(지도 모양 그대로면 승강부 바로 밑에
// 붙어 비스듬한 위 시점에서 가려져 고를 수 없다), 통신(안테나) · 제어부(옆면 함)는 지도 크기에서는 안 보이는 작은 부착물로 붙인다.
// 센서 · 통신 · 제어부의 자리는 부품을 구분해 보이려고 정한 임의 자리다.

const boxOf = (part: OhtBodyBox['part']): OhtBodyBox => OHT_BODY_BOXES.find((b) => b.part === part)!
const DRIVE_TOP = boxOf('drive').at[1] + boxOf('drive').size[1] / 2
const HOIST_BOTTOM = boxOf('hoist').at[1] - boxOf('hoist').size[1] / 2
/** 상세에서 그리퍼를 내려 그리는 거리(m) */
const GRIPPER_DROP = 0.25
const GRIPPER_TOP = boxOf('gripper').at[1] + boxOf('gripper').size[1] / 2 - GRIPPER_DROP
const WIRE_LENGTH = HOIST_BOTTOM - GRIPPER_TOP
const WIRE_Y = (HOIST_BOTTOM + GRIPPER_TOP) / 2
const bodyPrim = (part: OhtBodyBox['part'], dropY = 0): Prim => {
  const b = boxOf(part)
  return { shape: 'box', size: [...b.size], at: [b.at[0], b.at[1] - dropY, b.at[2]] }
}

/** 부품이 아닌 참고 도형(레일, 주행부 위) — 고를 수 없다 */
export const OHT_CONTEXT_PRIMS: readonly Prim[] = [{ shape: 'box', size: [2.4, 0.1, 0.3], at: [0, DRIVE_TOP + 0.05, 0] }]

export const OHT_SCHEMATIC: Record<OhtPartId, readonly Prim[]> = {
  drive: [bodyPrim('drive')],
  hoist: [
    bodyPrim('hoist'),
    { shape: 'cylinder', radius: 0.012, length: WIRE_LENGTH, axis: 'y', at: [-0.25, WIRE_Y, -0.18] },
    { shape: 'cylinder', radius: 0.012, length: WIRE_LENGTH, axis: 'y', at: [0.25, WIRE_Y, -0.18] },
    { shape: 'cylinder', radius: 0.012, length: WIRE_LENGTH, axis: 'y', at: [0, WIRE_Y, 0.18] },
  ],
  gripper: [bodyPrim('gripper', GRIPPER_DROP)],
  sensor: [bodyPrim('sensor')],
  comm: [
    { shape: 'cylinder', radius: 0.015, length: 0.2, axis: 'y', at: [-0.5, DRIVE_TOP + 0.1, 0.25] },
    { shape: 'sphere', radius: 0.035, at: [-0.5, DRIVE_TOP + 0.23, 0.25] },
  ],
  control: [{ shape: 'box', size: [0.4, 0.22, 0.05], at: [-0.1, boxOf('hoist').at[1], BW / 2 + 0.025] }],
}

export interface Box3Like {
  min: [number, number, number]
  max: [number, number, number]
}

/** 도형 하나의 축 정렬 경계 */
export function primBounds(p: Prim): Box3Like {
  const half: [number, number, number] =
    p.shape === 'box'
      ? [p.size[0] / 2, p.size[1] / 2, p.size[2] / 2]
      : p.shape === 'sphere'
        ? [p.radius, p.radius, p.radius]
        : p.axis === 'x'
          ? [p.length / 2, p.radius, p.radius]
          : p.axis === 'y'
            ? [p.radius, p.length / 2, p.radius]
            : [p.radius, p.radius, p.length / 2]
  return { min: [p.at[0] - half[0], p.at[1] - half[1], p.at[2] - half[2]], max: [p.at[0] + half[0], p.at[1] + half[1], p.at[2] + half[2]] }
}

export function unionBounds(list: readonly Box3Like[]): Box3Like {
  const min: [number, number, number] = [Infinity, Infinity, Infinity]
  const max: [number, number, number] = [-Infinity, -Infinity, -Infinity]
  for (const b of list)
    for (let k = 0; k < 3; k++) {
      min[k] = Math.min(min[k], b.min[k])
      max[k] = Math.max(max[k], b.max[k])
    }
  return { min, max }
}

/** 모델 전체(부품 + 참고 도형) 경계 — 처음 카메라 구도의 기준 */
export function schematicBounds(): Box3Like {
  return unionBounds([...OHT_CONTEXT_PRIMS, ...OHT_PART_IDS.flatMap((id) => OHT_SCHEMATIC[id])].map(primBounds))
}

/** 경계를 감싸는 구(가운데 · 반지름) */
export function boundingSphere(b: Box3Like): { center: [number, number, number]; radius: number } {
  const center: [number, number, number] = [(b.min[0] + b.max[0]) / 2, (b.min[1] + b.max[1]) / 2, (b.min[2] + b.max[2]) / 2]
  const radius = Math.hypot(b.max[0] - center[0], b.max[1] - center[1], b.max[2] - center[2])
  return { center, radius }
}

/** 카메라 세로 화각(도) · 처음 보는 방향(모델 가운데에서 카메라 쪽, 앞 · 오른쪽 · 위에서 비스듬히) */
export const OHT_FOV_DEG = 35
export const OHT_VIEW_DIR: readonly [number, number, number] = [1, 0.55, 1.15]

/**
 * 반지름 r인 구가 화면(세로 화각 fovY, 가로/세로 비 aspect)에 잘리지 않고 다 들어오는 카메라 거리. 세로 · 가로 중 좁은 쪽 화각으로 잰다 —
 * 좁고 긴 영역(세로로 긴 작은 패널)에서도 모델 양옆이 잘리지 않는다. aspect가 0 · 음수 · NaN(크기 0 영역)이면 1로 본다
 */
export function fitDistance(radius: number, fovYDeg: number, aspect: number, margin = 1.1): number {
  const a = Number.isFinite(aspect) && aspect > 0 ? aspect : 1
  const halfY = (fovYDeg * Math.PI) / 360
  const halfX = Math.atan(Math.tan(halfY) * a)
  return (radius * margin) / Math.sin(Math.min(halfY, halfX))
}

/**
 * 처음 구도 거리: 경계 상자 꼭짓점 8개가 화면(가장자리 여백 margin 비율)에 모두 들어오는 가장 가까운 거리.
 * 구 기준(fitDistance)보다 화면을 넉넉히 쓴다(긴 레일 때문에 구가 커져 모델이 작아 보이던 것). dir = 바라보는 점에서 카메라 쪽 방향(위쪽 +Y)
 */
export function fitBoxDistance(b: Box3Like, dir: readonly [number, number, number], fovYDeg: number, aspect: number, margin = 0.08): number {
  const a = Number.isFinite(aspect) && aspect > 0 ? aspect : 1
  const tanY = Math.tan((fovYDeg * Math.PI) / 360) * (1 - margin)
  const tanX = tanY * a
  const { center, radius } = boundingSphere(b)
  const n = Math.hypot(dir[0], dir[1], dir[2]) || 1
  const f = [-dir[0] / n, -dir[1] / n, -dir[2] / n] // 카메라가 보는 방향
  // 오른쪽 = f × 위(0,1,0), 위쪽 = 오른쪽 × f
  // 바로 위 · 아래에서 보면 f × 위가 0 — 그때는 오른쪽을 +X로
  const rn = Math.hypot(f[2], f[0])
  const r = rn > 1e-6 ? [-f[2] / rn, 0, f[0] / rn] : [1, 0, 0]
  const u = [r[1] * f[2] - r[2] * f[1], r[2] * f[0] - r[0] * f[2], r[0] * f[1] - r[1] * f[0]]
  const corners = [b.min[0], b.max[0]].flatMap((x) => [b.min[1], b.max[1]].flatMap((y) => [b.min[2], b.max[2]].map((z) => [x - center[0], y - center[1], z - center[2]])))
  const fits = (d: number) =>
    corners.every((c) => {
      // 카메라 = 가운데 − f·d. 꼭짓점의 카메라 기준 좌표
      const p = [c[0] + f[0] * d, c[1] + f[1] * d, c[2] + f[2] * d]
      const z = p[0] * f[0] + p[1] * f[1] + p[2] * f[2]
      if (z <= 1e-6) return false
      return Math.abs(p[0] * r[0] + p[1] * r[1] + p[2] * r[2]) <= tanX * z && Math.abs(p[0] * u[0] + p[1] * u[1] + p[2] * u[2]) <= tanY * z
    })
  // 구 기준 거리는 늘 들어온다 — 그 아래에서 가장 가까운 거리를 반씩 좁혀 찾는다
  let hi = fitDistance(radius, fovYDeg, a, 1 / (1 - margin))
  let lo = radius * 0.5
  if (fits(lo)) return lo
  for (let k = 0; k < 40; k++) {
    const mid = (lo + hi) / 2
    if (fits(mid)) hi = mid
    else lo = mid
  }
  return hi
}
