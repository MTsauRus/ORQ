// DSH-531 3D 견학 — 반도체 클린룸 꾸밈(tourEngine.ts 의 TOUR_FAB_DECOR). 모두 직접 만든 도형(외부 모델 · 그림 없음), 한 번 만들어 합치거나 인스턴스로 그린다.
//   늘 그리는 것(그리기 호출 5): 상자 인스턴스 1(장비 몸체 · EFEM · 스토커 · 기둥 — 예전 장비 상자 자리를 대신) · 천장(FFU 격자) 1 · 노광 구역 노란 천장 1
//                              · 벽 1 · 바닥 덧칠(노광 구역 · 베이 간 통로 선) 1
//   가까이만(FAB_DETAIL_M 안, 칸(CELL_M)마다 메시 1 — 처음 다가갈 때 만든다): 로드포트 · 창 · 표지판 · 표시등 · 패널 이음 · 덕트 · 레일 걸이 · 레일 이음.
//     색 · 음영을 정점 색에 구워 빛 계산 없는 재질(MeshBasic)로 그린다.
// 빈 곳 채움(2026-11-16, 그리기 호출은 그대로 — 위 상자 인스턴스와 자세한 칸에 넣는다): 장비 줄 뒤 서비스 체이스 벽(문 · 환기 그릴) · 체이스 안 보조 설비(펌프 · 칠러 ·
//   가스 캐비닛 · 분전반) · 장비 위 케이블 트레이와 색 배관 · 체이스 배기 덕트 · 레일 아래/옆 보관 선반(맵 UTB · LSTB · RSTB 포트 자리) · 통로 가운데 계측 · 세정 · 검사 장비와
//   FOUP 선반 · 작업대 · 벽 설비(소화전 · 분전반 · 비상 샤워 · 패스 박스) · 에어 샤워 입구 · 로드포트 앞 바닥 선 · 장비 EMO 단추 · 천장 스프링클러/감지기(무늬).
//   모두 맵에서 정해지는 빈 자리에만 놓는다(레일 · 장비 · 포트 · 기둥과 겹치지 않게 점유 표로 확인).
// 레일 · 차량 · 이재 그림은 건드리지 않는다. 자리 계산은 fabLayout.ts(순수 — scripts/check-tour-fab.ts).
import * as THREE from 'three'

import { isRailBuffer, poseOf, sceneOf, type Map3dIndex } from './map3d.ts'
import {
  Occupancy,
  SPOT_HANGER,
  SPOT_STRIDE,
  chunkGrid,
  chunkIndex,
  clearRuns,
  columnSpots,
  fillerSpots,
  freeSpan,
  hash2,
  hashId,
  lithoZones,
  railSpots,
  rectDist2,
  rowCoord,
  rowPoint,
  snapGrid,
  sphereInRange,
  toolFront,
  toolRows,
  toolVariant,
  wallFixtures,
  type Rect,
  type ToolFront,
  type ToolVariant,
} from './fabLayout.ts'

/** 천장 높이(m) — 레일(3.6 ~ 4.0 m) 위 */
export const FAB_CEIL_M = 5
/** 자세한 부분(로드포트 · 표시등 · 걸이 …)을 그리는 거리(m) · 켜고 끌 때 깜빡이지 않게 두는 여유 */
export const FAB_DETAIL_M = 60
const DETAIL_HYST_M = 6
/** 자세한 부분을 묶는 칸 한 변(m) */
const CELL_M = 40
/** 상자(장비 · 기둥 · 체이스 벽 · 통로 장비) 인스턴스를 묶는 칸 한 변(m) — 자세한 칸 2 × 2. 묶음마다 경계 구가 있어 화면 밖 · 안개 밖은 그리지 않는다 */
export const FAB_CHUNK_M = CELL_M * 2
/** 안개 끝에서 이만큼(m) 더 먼 묶음부터 숨긴다 */
const FOG_MARGIN_M = 8
/** 맵 범위에서 벽까지(m) */
const WALL_MARGIN_M = 5
/** 천장 격자 한 묶음(2 × 2 칸, m) */
const CEIL_MODULE_M = 2.4
/** 벽 패널 폭(m) */
const WALL_PANEL_M = 1.2
/** 기둥: 굵기 · 간격(m) */
const COLUMN_M = 0.6
const COLUMN_PITCH_X = 15
const COLUMN_PITCH_Z = 12
/** 레일 걸이 간격(m) */
const HANGER_EVERY_M = 3
/** 로드포트 받침 윗면 높이(m) — 정거장 받침대(0.9) 바로 아래 */
const PORT_TOP_M = 0.88
/** 벽 설비 간격 · 모서리 여유(m) */
const FIXTURE_PITCH_M = 7.2
/** 빈 바닥 채움 격자(m): 체이스 보조 설비는 칸마다, 통로 가운데 장비는 두 칸마다 */
const FILL_PITCH_M = 2.4
/** 장비 위 배관 · 트레이 높이(m) */
const RACK_Y = 4.58
/** 통로 채움 물건 크기 [길이, 높이, 폭](m): 계측 장비 · 세정 벤치(아래 몸체) · FOUP 선반 · 작업대 · 검사 장비 */
const FILL_SIZE: readonly (readonly [number, number, number])[] = [
  [2.0, 1.7, 1.5],
  [2.8, 0.95, 1.1],
  [2.4, 1.9, 0.6],
  [1.6, 0.74, 0.7],
  [1.8, 2.1, 1.6],
]
/** 체이스 보조 설비 크기: 펌프 · 칠러 · 가스 캐비닛 · 분전반 */
const CHASE_SIZE: readonly (readonly [number, number, number])[] = [
  [1.1, 1.3, 0.7],
  [0.9, 1.25, 0.8],
  [1.2, 2.1, 0.6],
  [1.6, 2.0, 0.45],
]
/** 채움 물건 한 개의 숫자 수: x · z · 길이 방향이 X 인지 · 종류(0 ~ 4 통로, 5 ~ 8 체이스) · 노광 구역인지 */
const FILL_STRIDE = 5
/** 보관 선반 한 개의 숫자 수: x · 윗면 y · z · 방향 x · 방향 z · 종류(0 레일 아래 · 1 레일 옆) · FOUP 있음 */
const BUF_STRIDE = 7
/** 노광 구역 색(노란 조명) */
const LITHO_TINT = '#fff3c0'

export interface FabDecorOptions {
  /** 바닥 타일 한 변(m)과 바닥 무늬가 시작하는 자리(장면 — u = (x − x0) / 타일, v = (z0 − z) / 타일) */
  floorTileM: number
  floorOrigin: { x: number; z: number }
  /** 레일 단면(m) */
  railW: number
  railH: number
}

type RGB = readonly [number, number, number]
/** 색(#rrggbb) → 정점 색(선형) */
const lin = (hex: string): RGB => {
  const c = new THREE.Color(hex)
  return [c.r, c.g, c.b]
}
const dim = (c: RGB, k: number): RGB => [c[0] * k + 0.05, c[1] * k + 0.05, c[2] * k + 0.05]

/** 자세한 부분 색 */
const C = {
  plinth: lin('#5a636f'),
  seam: lin('#aab3be'),
  glass: lin('#4b6079'),
  topUnit: lin('#d3dae2'),
  duct: lin('#c2cbd6'),
  cabinet: lin('#dbe0e7'),
  stage: lin('#3d4755'),
  door: lin('#2f3947'),
  pole: lin('#8a94a1'),
  bracket: lin('#7f8a98'),
  rod: lin('#b4bdc8'),
  joint: lin('#6c7786'),
  tray: lin('#9aa4b0'),
  grille: lin('#b3bcc7'),
  slat: lin('#8d97a4'),
  foup: lin('#dfe6ee'),
  shelf: lin('#8792a0'),
  white: lin('#eef1f4'),
  steel: lin('#c5ccd5'),
  pump: lin('#5d6b7d'),
  cream: lin('#e9e2c4'),
  panel: lin('#b9c0c9'),
  red: lin('#c8322b'),
  safety: lin('#f2c81e'),
  green: lin('#1f9d55'),
  screen: lin('#27405c'),
  partition: lin('#7f93aa'),
}
/** 배관 색(매체마다 다른 색 — 색으로 구분하는 관례) */
const PIPES = [lin('#e0b91f'), lin('#2f9e62'), lin('#2f74c0'), lin('#c8572b'), lin('#d9dde3')]
/** 바닥 선(노랑) */
const LINE = lin('#e3bd1c')
/** 표지판 색(장비 그룹에 따라) */
const ACCENTS = [lin('#2f6fb5'), lin('#1f8f86'), lin('#d9822b'), lin('#6b5fc7')]
/** 표시등: 0 초록 · 1 노랑 · 2 빨강 */
const LIGHTS = [lin('#2fe06a'), lin('#ffd21f'), lin('#ff3b30')]

// 상자 면(Quads.box mask)
const PX = 1
const NX = 2
const PY = 4
const NY = 8
const PZ = 16
const NZ = 32
const SIDES = PX | NX | PZ | NZ
const NO_BOTTOM = SIDES | PY
/** 면: [법선 축, 부호, 첫째 축, 둘째 축] — 첫째 × 둘째 = 법선(바깥에서 보아 반시계) */
const FACES: readonly (readonly [number, number, number, number])[] = [
  [0, 1, 1, 2],
  [0, -1, 2, 1],
  [1, 1, 2, 0],
  [1, -1, 0, 2],
  [2, 1, 0, 1],
  [2, -1, 1, 0],
]
const CORNERS: readonly (readonly [number, number])[] = [
  [-1, -1],
  [1, -1],
  [1, 1],
  [-1, 1],
]

/** 정점 색을 가진 사각형 묶음(상자의 고른 면만) → 메시 한 개 */
class Quads {
  private readonly pos: number[] = []
  private readonly col: number[] = []
  private readonly idx: number[] = []

  get empty() {
    return this.idx.length === 0
  }

  /**
   * 상자: 중심(cx, cy, cz) · 크기(sx 앞뒤 · sy 높이 · sz 옆), (ux, uz) = 상자 앞(로컬 X) 방향. mask = 그릴 면.
   * 면마다 방향에 따라 밝기를 다르게(구운 음영), ao > 0 이면 아래쪽 정점을 그만큼 어둡게
   */
  box(cx: number, cy: number, cz: number, sx: number, sy: number, sz: number, ux: number, uz: number, c: RGB, mask = NO_BOTTOM, ao = 0) {
    const h = [sx / 2, sy / 2, sz / 2]
    const l = [0, 0, 0]
    for (let f = 0; f < 6; f++) {
      if (!(mask & (1 << f))) continue
      const [n, sign, a, b] = FACES[f]
      let shade: number
      if (n === 1) shade = sign > 0 ? 1 : 0.55
      else {
        const wx = (n === 0 ? ux : -uz) * sign
        const wz = (n === 0 ? uz : ux) * sign
        shade = 0.8 + 0.1 * (wx * 0.6 + wz * 0.8)
      }
      const base = this.pos.length / 3
      for (const [ka, kb] of CORNERS) {
        l[n] = sign * h[n]
        l[a] = ka * h[a]
        l[b] = kb * h[b]
        this.pos.push(cx + l[0] * ux - l[2] * uz, cy + l[1], cz + l[0] * uz + l[2] * ux)
        const k = shade * (ao > 0 && l[1] < 0 ? 1 - ao : 1) * 255
        this.col.push(c[0] * k, c[1] * k, c[2] * k)
      }
      this.idx.push(base, base + 1, base + 2, base, base + 2, base + 3)
    }
  }

  geometry(): THREE.BufferGeometry {
    const g = new THREE.BufferGeometry()
    g.setAttribute('position', new THREE.BufferAttribute(new Float32Array(this.pos), 3))
    g.setAttribute('color', new THREE.BufferAttribute(new Uint8Array(this.col.map((v) => Math.min(255, Math.round(v)))), 3, true))
    const n = this.pos.length / 3
    g.setIndex(new THREE.BufferAttribute(n > 65535 ? new Uint32Array(this.idx) : new Uint16Array(this.idx), 1))
    g.computeBoundingSphere()
    return g
  }
}

/** 바닥 · 천장에 평평하게 놓는 사각형 묶음(무늬 좌표 · 정점 색) */
class Flats {
  readonly pos: number[] = []
  readonly uv: number[] = []
  readonly col: number[] = []
  readonly nor: number[] = []
  readonly idx: number[] = []

  /** up = 위를 보는 면(바닥) · 아니면 아래를 보는 면(천장). uvOf = 장면 (x, z) → 무늬 좌표 */
  quad(r: Rect, y: number, up: boolean, uvOf: (x: number, z: number) => [number, number], c: RGB = [1, 1, 1]) {
    const base = this.pos.length / 3
    const pts: [number, number][] = [
      [r.minX, r.maxZ],
      [r.maxX, r.maxZ],
      [r.maxX, r.minZ],
      [r.minX, r.minZ],
    ]
    if (!up) pts.reverse()
    for (const [x, z] of pts) {
      this.pos.push(x, y, z)
      this.uv.push(...uvOf(x, z))
      this.col.push(c[0], c[1], c[2])
      this.nor.push(0, up ? 1 : -1, 0)
    }
    this.idx.push(base, base + 1, base + 2, base, base + 2, base + 3)
  }

  geometry(): THREE.BufferGeometry {
    const g = new THREE.BufferGeometry()
    g.setAttribute('position', new THREE.Float32BufferAttribute(this.pos, 3))
    g.setAttribute('normal', new THREE.Float32BufferAttribute(this.nor, 3))
    g.setAttribute('uv', new THREE.Float32BufferAttribute(this.uv, 2))
    g.setAttribute('color', new THREE.Float32BufferAttribute(this.col, 3))
    g.setIndex(this.idx)
    return g
  }
}

function canvasTexture(w: number, h: number, draw: (g: CanvasRenderingContext2D) => void): THREE.CanvasTexture {
  const c = document.createElement('canvas')
  c.width = w
  c.height = h
  draw(c.getContext('2d')!)
  const t = new THREE.CanvasTexture(c)
  t.wrapS = t.wrapT = THREE.RepeatWrapping
  t.anisotropy = 8
  t.colorSpace = THREE.SRGBColorSpace
  return t
}

/**
 * 클린룸 올림 바닥(액세스 플로어) 무늬: 캔버스 한 장 = 2 × 2 타일(타일 600 mm → 캔버스 한 변 = 1.2 m). 타일마다 이음선,
 * 대각선 두 장은 구멍이 촘촘한 타공 타일 · 나머지는 옅은 구멍. rx · rz = 바닥 전체에 반복할 장 수
 */
export function fabFloorTexture(rx = 1, rz = 1): THREE.CanvasTexture {
  const t = canvasTexture(256, 256, (g) => {
    g.fillStyle = '#e1e5ea'
    g.fillRect(0, 0, 256, 256)
    for (let ty = 0; ty < 2; ty++)
      for (let tx = 0; tx < 2; tx++) {
        const x0 = tx * 128
        const y0 = ty * 128
        const perforated = tx === ty
        g.fillStyle = perforated ? '#dde2e8' : '#e4e8ed'
        g.fillRect(x0, y0, 128, 128)
        g.fillStyle = perforated ? '#b9c1cb' : '#d2d8df'
        const step = perforated ? 8 : 16
        const r = perforated ? 1.6 : 1.1
        for (let y = step; y < 128; y += step)
          for (let x = step; x < 128; x += step) {
            g.beginPath()
            g.arc(x0 + x, y0 + y, r, 0, Math.PI * 2)
            g.fill()
          }
        g.strokeStyle = '#aeb7c2'
        g.lineWidth = 2
        g.strokeRect(x0 + 1, y0 + 1, 126, 126)
      }
  })
  t.repeat.set(rx, rz)
  return t
}

/** 천장 무늬: 한 장 = 2 × 2 칸(1.2 m 칸). 세 칸은 FFU(팬 필터 — 밝은 흰 판), 한 칸은 조명(LED 줄 2개). 칸 사이는 T 바 */
function ceilingTexture(): THREE.CanvasTexture {
  return canvasTexture(256, 256, (g) => {
    g.fillStyle = '#a9b2bd'
    g.fillRect(0, 0, 256, 256)
    for (let ty = 0; ty < 2; ty++)
      for (let tx = 0; tx < 2; tx++) {
        const x0 = tx * 128 + 3
        const y0 = ty * 128 + 3
        if (tx === 0 && ty === 1) {
          g.fillStyle = '#e9edf2'
          g.fillRect(x0, y0, 122, 122)
          g.fillStyle = '#c9d1da'
          g.fillRect(x0 + 22, y0 + 10, 26, 102)
          g.fillRect(x0 + 74, y0 + 10, 26, 102)
          g.fillStyle = '#ffffff'
          g.fillRect(x0 + 25, y0 + 13, 20, 96)
          g.fillRect(x0 + 77, y0 + 13, 20, 96)
          continue
        }
        g.fillStyle = '#dfe5ec'
        g.fillRect(x0, y0, 122, 122)
        g.fillStyle = '#fbfdff'
        g.fillRect(x0 + 8, y0 + 8, 106, 106)
        g.fillStyle = '#eef3f8'
        for (let y = 16; y < 110; y += 8) g.fillRect(x0 + 12, y0 + y, 98, 2)
      }
    // 스프링클러 머리(T 바가 만나는 곳) · 연기 감지기(조명 칸 가운데, 빨간 점)
    g.fillStyle = '#7d8794'
    for (const [x, y] of [[0, 0], [256, 0], [0, 256], [256, 256], [128, 128]]) {
      g.beginPath()
      g.arc(x, y, 5, 0, Math.PI * 2)
      g.fill()
    }
    g.fillStyle = '#b4bcc6'
    g.beginPath()
    g.arc(64, 192, 8, 0, Math.PI * 2)
    g.fill()
    g.fillStyle = '#f7f9fb'
    g.beginPath()
    g.arc(64, 192, 6, 0, Math.PI * 2)
    g.fill()
    g.fillStyle = '#e0453a'
    g.fillRect(63, 191, 3, 3)
  })
}

/** 벽 패널 무늬: 한 장 = 패널 한 폭(1.2 m) × 벽 높이. 세로 이음 · 가로 이음 · 맨 아래 환기 그릴(리턴 에어) */
function wallTexture(): THREE.CanvasTexture {
  return canvasTexture(64, 256, (g) => {
    g.fillStyle = '#edf0f4'
    g.fillRect(0, 0, 64, 256)
    g.fillStyle = '#c3cbd5'
    g.fillRect(0, 0, 2, 256)
    g.fillRect(0, 108, 64, 2)
    g.fillRect(0, 4, 64, 3)
    // 아래 0.7 m: 환기 그릴
    g.fillStyle = '#cbd2db'
    g.fillRect(6, 220, 54, 32)
    g.fillStyle = '#9da7b3'
    for (let y = 223; y < 250; y += 5) g.fillRect(8, y, 50, 2)
  })
}

interface Tool {
  x: number
  z: number
  /** 절반 크기(장면 X · Z) · 높이 */
  hx: number
  hz: number
  h: number
  v: ToolVariant
  f: ToolFront | null
  /** EFEM(앞 로드포트 모듈): 깊이 · 높이 · 옆 범위. 포트가 없거나 너무 가까우면 없음 */
  efem: { depth: number; he: number; lo: number; hi: number } | null
  duct: boolean
  litho: boolean
  /** 줄 안에서: 체이스 벽 자리(장비 중심 기준 앞 방향 m, 줄이 없으면 null) · 다음 장비까지 옆 거리(배관을 이을 수 있을 때만, 아니면 0) */
  wallU: number | null
  rackTo: number
  /** 다음 장비와의 틈에 벽이 서 있으면: 틈 가운데(옆 방향 m) · 틈 폭 */
  gap: { at: number; w: number } | null
  /** 문(true) · 환기 그릴(false) 고르기 등에 쓰는 id 해시 */
  hash: number
}

interface Cell {
  rect: Rect
  tools: number[]
  spots: number[]
  /** 기둥 번호 · 보관 선반 · 채움 물건 · 벽 설비(각 배열의 시작 번호) · 그 밖(에어 샤워 입구) */
  columns: number[]
  buffers: number[]
  fillers: number[]
  fixtures: number[]
  extra: ((q: Quads) => void)[]
  mesh: THREE.Mesh | null
  on: boolean
}

export class FabDecor {
  /** 꾸밈 전체 — 장면에 넣고 visible 로 켜고 끈다 */
  readonly group = new THREE.Group()
  /** 방 범위(벽 안쪽, 장면 m) */
  readonly room: Rect
  private readonly opts: FabDecorOptions
  private readonly tools: Tool[] = []
  /** 레일 걸이 · 이음 자리(fabLayout.railSpots) */
  private readonly spots: number[] = []
  private columns: number[] = []
  private readonly buffers: number[] = []
  private readonly fillers: number[] = []
  private fixtures: number[] = []
  private readonly cells: Cell[] = []
  /** 자세한 부분 재질: 빛 계산 없음. 면에 붙인 판 · 바닥 선이 뒤 면과 겹쳐 깜빡이지 않게 깊이를 조금 당긴다 */
  private readonly detailMat = new THREE.MeshBasicMaterial({ vertexColors: true, polygonOffset: true, polygonOffsetFactor: -1, polygonOffsetUnits: -2 })
  /** 상자 인스턴스 묶음(FAB_CHUNK_M 칸마다 메시 1) */
  private readonly chunks: THREE.InstancedMesh[] = []
  /** 자세한 부분을 그리는 거리(m) — 자동 품질(quality.ts)이 줄일 수 있다 */
  detailM = FAB_DETAIL_M
  /** 지금 켜져 있는 상자 묶음 수 · 자세한 칸 수(측정용 — 화면 밖 묶음은 three.js 가 더 걸러 낸다) */
  shownChunks = 0
  shownCells = 0
  private readonly textures: THREE.Texture[] = []
  /** 만든 자세한 칸 수(측정용) */
  builtCells = 0

  constructor(idx: Map3dIndex, opts: FabDecorOptions) {
    this.opts = opts
    this.group.name = 'fabDecor'
    const portsOf = new Map<string, { x: number; z: number }[]>()
    for (const p of idx.map.ports) {
      if (!p.equipment || isRailBuffer(p)) continue
      const [x, , z] = sceneOf(idx, p.x, p.y, 0)
      const list = portsOf.get(p.equipment)
      if (list) list.push({ x, z })
      else portsOf.set(p.equipment, [{ x, z }])
    }
    const bounds: Rect = { ...idx.extent }
    for (const e of idx.map.equipment) {
      const hx = e.width / 2000
      const hz = e.depth / 2000
      const h = e.height / 1000
      if (!(hx > 0 && hz > 0 && h > 0)) continue
      const [x, , z] = sceneOf(idx, e.x, e.y, 0)
      const v = toolVariant(e.id, e.toolGroup)
      const f = toolFront(x, z, hx, hz, portsOf.get(e.id) ?? [])
      let efem: Tool['efem'] = null
      if (f && f.portDist - f.half >= 0.9) {
        efem = {
          depth: f.portDist - f.half - 0.42 - v.trim * 0.02,
          he: Math.min(1.84 + v.trim * 0.03, h - 0.1 - v.trim * 0.01),
          lo: f.lats[0] - 0.45,
          hi: f.lats[f.lats.length - 1] + 0.45,
        }
      }
      this.tools.push({ x, z, hx, hz, h, v, f, efem, duct: false, litho: v.kind === 'litho', wallU: null, rackTo: 0, gap: null, hash: hashId(e.id) })
      bounds.minX = Math.min(bounds.minX, x - hx)
      bounds.maxX = Math.max(bounds.maxX, x + hx)
      bounds.minZ = Math.min(bounds.minZ, z - hz)
      bounds.maxZ = Math.max(bounds.maxZ, z + hz)
    }
    if (!Number.isFinite(bounds.minX)) bounds.minX = bounds.maxX = bounds.minZ = bounds.maxZ = 0
    const snapped = snapGrid(
      { minX: bounds.minX - WALL_MARGIN_M, maxX: bounds.maxX + WALL_MARGIN_M, minZ: bounds.minZ - WALL_MARGIN_M, maxZ: bounds.maxZ + WALL_MARGIN_M },
      CEIL_MODULE_M,
    )
    const room = (this.room = snapped.rect)

    // 레일 · 장비가 차지한 바닥(기둥 · 덕트 · 높은 스토커가 레일과 겹치지 않게) + 베이 범위 + 레일 걸이 자리
    const railOcc = new Occupancy(room, 0.5)
    const toolOcc = new Occupancy(room, 0.5)
    const bays = new Map<string, Rect>()
    const interbays: Rect[] = []
    for (const [id, p] of idx.paths) {
      const bay = idx.links.get(id)?.bay ?? ''
      let r = bays.get(bay)
      if (!r) bays.set(bay, (r = { minX: Infinity, maxX: -Infinity, minZ: Infinity, maxZ: -Infinity }))
      for (let i = 0; i < p.cum.length; i++) {
        const x = p.pts[i * 3]
        const z = p.pts[i * 3 + 2]
        r.minX = Math.min(r.minX, x)
        r.maxX = Math.max(r.maxX, x)
        r.minZ = Math.min(r.minZ, z)
        r.maxZ = Math.max(r.maxZ, z)
        if (i === 0) continue
        const ax = p.pts[i * 3 - 3]
        const az = p.pts[i * 3 - 1]
        const n = Math.max(1, Math.ceil((p.cum[i] - p.cum[i - 1]) / 0.4))
        for (let k = 0; k <= n; k++) railOcc.markPoint(ax + ((x - ax) * k) / n, az + ((z - az) * k) / n)
      }
      railSpots(p.pts, p.cum, HANGER_EVERY_M, this.spots)
    }
    const bayRects: Rect[] = []
    for (const [name, r] of bays) {
      if (name === '') continue
      if (/^inter/i.test(name)) interbays.push(r)
      else bayRects.push(r)
    }
    const ceil = FAB_CEIL_M
    for (const t of this.tools) {
      toolOcc.markRect({ minX: t.x - t.hx - 0.7, maxX: t.x + t.hx + 0.7, minZ: t.z - t.hz - 0.7, maxZ: t.z + t.hz + 0.7 })
      if (t.f && t.efem) {
        // EFEM · 로드포트 자리
        const a = this.at(t, t.f.half, t.efem.lo - 0.4)
        const b = this.at(t, t.f.portDist + 0.8, t.efem.hi + 0.4)
        toolOcc.markRect({ minX: Math.min(a[0], b[0]), maxX: Math.max(a[0], b[0]), minZ: Math.min(a[1], b[1]), maxZ: Math.max(a[1], b[1]) })
      }
      if (t.v.kind === 'stocker') {
        // 스토커: 위로 레일이 지나가지 않으면 천장 가까이까지
        let clear = true
        for (let z = t.z - t.hz; clear && z <= t.z + t.hz; z += 0.5) for (let x = t.x - t.hx; x <= t.x + t.hx; x += 0.5) if (railOcc.blocked(x, z, 0.5)) clear = false
        if (clear) t.h = ceil - 0.6
      } else if (t.v.duct) {
        const [dx, dz] = this.ductAt(t)
        t.duct = !railOcc.blocked(dx, dz, 0.8)
      }
    }
    const zones = lithoZones(
      bayRects,
      this.tools.map((t) => ({ x: t.x, z: t.z, litho: t.litho })),
    )
    const inZone = (x: number, z: number) => zones.some((r) => x >= r.minX && x <= r.maxX && z >= r.minZ && z <= r.maxZ)
    for (const t of this.tools) t.litho = inZone(t.x, t.z)

    const columns = columnSpots(room, COLUMN_PITCH_X, COLUMN_PITCH_Z, (x, z) => railOcc.blocked(x, z, 1.6) || toolOcc.blocked(x, z, 0.5))
    this.columns = columns
    const colOcc = new Occupancy(room, 0.5)
    for (let i = 0; i < columns.length; i += 2) colOcc.markRect({ minX: columns[i] - 0.4, maxX: columns[i] + 0.4, minZ: columns[i + 1] - 0.4, maxZ: columns[i + 1] + 0.4 })

    // 장비 줄 → 뒤쪽 서비스 체이스 벽(레일이 지나는 곳은 비운다) · 체이스 범위 · 장비 사이 배관/문 자리
    const chaseOcc = new Occupancy(room, 0.5)
    const walls: number[] = []
    const rowTools = this.tools.map((t, i) => ({ t, i })).filter((r) => r.t.f)
    const rows = toolRows(rowTools.map(({ t }) => ({ x: t.x, z: t.z, ux: t.f!.ux, uz: t.f!.uz, half: t.f!.half, halfLat: t.f!.halfLat })))
    for (const row of rows) {
      const { ux, uz } = row
      const railNear = (u: number, r: number) => (lat: number) => {
        const [x, z] = rowPoint(ux, uz, u, lat)
        return railOcc.blocked(x, z, r)
      }
      const runs = clearRuns(row.lo - 1.2, row.hi + 1.2, 0.5, railNear(row.wallU, 0.9), 2)
      for (const [a, b] of runs) {
        const [x, z] = rowPoint(ux, uz, row.wallU, (a + b) / 2)
        walls.push(x, z, ux !== 0 ? 0.12 : b - a, ux !== 0 ? b - a : 0.12)
        const hw = (ux !== 0 ? 0.06 : (b - a) / 2) + 0.3
        const hd = (ux !== 0 ? (b - a) / 2 : 0.06) + 0.3
        toolOcc.markRect({ minX: x - hw, maxX: x + hw, minZ: z - hd, maxZ: z + hd })
        const p = rowPoint(ux, uz, row.wallU - 0.1, a)
        const q = rowPoint(ux, uz, row.wallU - 4.3, b)
        chaseOcc.markRect({ minX: Math.min(p[0], q[0]), maxX: Math.max(p[0], q[0]), minZ: Math.min(p[1], q[1]), maxZ: Math.max(p[1], q[1]) })
      }
      const members = row.members.map((m) => rowTools[m].t)
      members.forEach((t, k) => {
        const [cu, lat] = rowCoord(ux, uz, t.x, t.z)
        t.wallU = row.wallU - cu
        const next = members[k + 1]
        if (!next) return
        const to = rowCoord(ux, uz, next.x, next.z)[1]
        // 배관 · 덕트를 다음 장비까지 이을 수 있는지(두 줄 모두 레일과 떨어져 있어야)
        const free = (u: number) => clearRuns(lat, to, 0.5, railNear(u, 0.7), 0).some(([a, b]) => a <= lat && b >= to)
        if (free(row.wallU + 0.9) && free(row.wallU - 0.7)) t.rackTo = to - lat
        const w = to - next.f!.halfLat - (lat + t.f!.halfLat)
        const at = lat + t.f!.halfLat + w / 2
        if (w >= 1.3 && runs.some(([a, b]) => a <= at - w / 2 && b >= at + w / 2)) t.gap = { at: at - lat, w }
      })
    }

    // 레일 아래 · 옆 보관 선반(맵의 UTB · LSTB · RSTB 포트). 로드포트 · 정거장 위나 기둥 · 다른 레일과 겹치는 자리는 뺀다
    const portOcc = new Occupancy(room, 0.5)
    for (const p of idx.map.ports) {
      if (isRailBuffer(p)) continue
      const [x, , z] = sceneOf(idx, p.x, p.y, 0)
      portOcc.markPoint(x, z)
    }
    for (const st of idx.map.stations) {
      const spot = st.link != null && st.offset != null ? poseOf(idx, { link: st.link, offset: st.offset }) : null
      const [x, , z] = sceneOf(idx, st.x, st.y, 0)
      portOcc.markPoint(spot ? spot.x : x, spot ? spot.z : z)
    }
    const pose = { x: 0, y: 0, z: 0, dx: 1, dy: 0, dz: 0 }
    for (const p of idx.map.ports) {
      if (!isRailBuffer(p) || p.link == null) continue
      if (!poseOf(idx, { link: p.link, offset: p.distance ?? 0 }, pose)) continue
      const d = Math.hypot(pose.dx, pose.dz)
      if (!(d > 0.5)) continue
      const [x, y, z] = sceneOf(idx, p.x, p.y, p.z)
      const side = p.type === 'UTB' ? 0 : 1
      // 레일 아래 선반은 호이스트가 내려가는 로드포트 위를 비우고, 옆 선반은 포트 바로 위만 아니면 된다
      if (portOcc.blocked(x, z, side === 0 ? 0.9 : 0.3) || colOcc.blocked(x, z, 0.5)) continue
      if (side === 1 && railOcc.blocked(x, z, 0.3)) continue
      const h = hashId(p.id)
      this.buffers.push(x, y, z, pose.dx / d, pose.dz / d, side, h % 5 < 2 ? 1 : 0)
    }

    // 빈 바닥 채움: 체이스 안 보조 설비(칸마다) · 통로 가운데 장비(두 칸마다). 레일 · 장비 · 포트 · 기둥에서 떨어진 칸만
    const inInterbay = (x: number, z: number) => interbays.some((r) => x >= r.minX - 2 && x <= r.maxX + 2 && z >= r.minZ - 2 && z <= r.maxZ + 2)
    const hard = (x: number, z: number) => railOcc.blocked(x, z, 1) || toolOcc.blocked(x, z, 0.5)
    const spotsF = fillerSpots(room, FILL_PITCH_M, 3, (x, z) => !inInterbay(x, z) && !railOcc.blocked(x, z, 2) && !toolOcc.blocked(x, z, 1) && !colOcc.blocked(x, z, 1.2))
    const aisle: number[] = []
    for (let s = 0; s < spotsF.length; s += 4) {
      const x = spotsF[s]
      const z = spotsF[s + 1]
      const i = spotsF[s + 2]
      const j = spotsF[s + 3]
      const h = hash2(i, j)
      const alongX = freeSpan(x, z, 1, 0, 8, 0.5, hard) + freeSpan(x, z, -1, 0, 8, 0.5, hard) > freeSpan(x, z, 0, 1, 8, 0.5, hard) + freeSpan(x, z, 0, -1, 8, 0.5, hard)
      if (chaseOcc.blocked(x, z, 0)) {
        if (h % 4 !== 3) this.fillers.push(x, z, alongX ? 1 : 0, 5 + ((h >>> 4) % 4), inZone(x, z) ? 1 : 0)
        continue
      }
      // 통로: 걸을 자리를 남기게 레일에서 3 m · 장비에서 2.4 m 넘게 떨어진 가운데만
      if (i % 2 !== 0 || j % 2 !== 0 || chaseOcc.blocked(x, z, 1.5) || railOcc.blocked(x, z, 3) || toolOcc.blocked(x, z, 2.4) || colOcc.blocked(x, z, 1.8)) continue
      const kind = (h >>> 4) % 5
      const litho = inZone(x, z) ? 1 : 0
      this.fillers.push(x, z, alongX ? 1 : 0, kind, litho)
      aisle.push(x, z, alongX ? 1 : 0, kind, litho)
    }

    // 벽 설비 · 에어 샤워 입구(−X 벽 가운데에서 레일과 떨어진 첫 자리)
    let gateZ = (room.minZ + room.maxZ) / 2
    for (let k = 0; k < 12 && railOcc.blocked(room.minX + 1.2, gateZ, 2.4); k++) gateZ += FIXTURE_PITCH_M
    const all = wallFixtures(room, FIXTURE_PITCH_M, 6)
    for (let s = 0; s < all.length; s += 5) {
      const nearGate = all[s] === room.minX && Math.abs(all[s + 1] - gateZ) < 9
      if (!nearGate && !railOcc.blocked(all[s] + all[s + 2] * 0.6, all[s + 1] + all[s + 3] * 0.6, 1.2)) this.fixtures.push(...all.slice(s, s + 5))
    }

    this.buildBoxes(columns, inZone, walls, aisle)
    this.buildShell(zones, interbays)

    // 자세한 부분을 칸으로 나눈다(메시는 처음 다가갈 때 만든다)
    const nx = Math.max(1, Math.ceil((room.maxX - room.minX) / CELL_M))
    const nz = Math.max(1, Math.ceil((room.maxZ - room.minZ) / CELL_M))
    for (let j = 0; j < nz; j++)
      for (let i = 0; i < nx; i++) {
        const minX = room.minX + i * CELL_M
        const minZ = room.minZ + j * CELL_M
        this.cells.push({ rect: { minX, maxX: minX + CELL_M, minZ, maxZ: minZ + CELL_M }, tools: [], spots: [], columns: [], buffers: [], fillers: [], fixtures: [], extra: [], mesh: null, on: false })
      }
    const cellOf = (x: number, z: number) => {
      const i = Math.min(nx - 1, Math.max(0, Math.floor((x - room.minX) / CELL_M)))
      const j = Math.min(nz - 1, Math.max(0, Math.floor((z - room.minZ) / CELL_M)))
      return this.cells[j * nx + i]
    }
    this.tools.forEach((t, i) => cellOf(t.x, t.z).tools.push(i))
    for (let s = 0; s < this.spots.length; s += SPOT_STRIDE) cellOf(this.spots[s], this.spots[s + 2]).spots.push(s)
    for (let s = 0; s < columns.length; s += 2) cellOf(columns[s], columns[s + 1]).columns.push(s)
    for (let s = 0; s < this.buffers.length; s += BUF_STRIDE) cellOf(this.buffers[s], this.buffers[s + 2]).buffers.push(s)
    for (let s = 0; s < this.fillers.length; s += FILL_STRIDE) cellOf(this.fillers[s], this.fillers[s + 1]).fillers.push(s)
    for (let s = 0; s < this.fixtures.length; s += 5) cellOf(this.fixtures[s], this.fixtures[s + 1]).fixtures.push(s)
    cellOf(room.minX, gateZ).extra.push((q) => this.gateDetail(q, room.minX, gateZ))
  }

  /** 장비 로컬 자리(앞 방향 lu · 옆 방향 lv) → 장면 [x, z] */
  private at(t: Tool, lu: number, lv: number): [number, number] {
    const ux = t.f?.ux ?? 1
    const uz = t.f?.uz ?? 0
    return [t.x + ux * lu - uz * lv, t.z + uz * lu + ux * lv]
  }

  private ductAt(t: Tool): [number, number] {
    return this.at(t, -(t.f?.half ?? t.hx) * 0.45, -(t.f?.halfLat ?? t.hz) * 0.5)
  }

  /** 상자 인스턴스 한 묶음: 장비 몸체 · EFEM · 기둥 · 기둥 아래 노란 보호대. 아래쪽을 어둡게(정점 색) */
  private buildBoxes(columns: number[], inZone: (x: number, z: number) => boolean, walls: number[], aisle: number[]) {
    const geo = new THREE.BoxGeometry(1, 1, 1)
    const pos = geo.getAttribute('position')
    const col = new Float32Array(pos.count * 3)
    for (let i = 0; i < pos.count; i++) col.fill(pos.getY(i) < 0 ? 0.7 : 1, i * 3, i * 3 + 3)
    geo.setAttribute('color', new THREE.BufferAttribute(col, 3))
    geo.computeBoundingSphere()
    const mat = new THREE.MeshLambertMaterial({ vertexColors: true, emissive: '#5a636e', emissiveIntensity: 0.35 })
    // 묶음(칸)마다 인스턴스 행렬 · 색을 모은 뒤 메시를 만든다
    const { nx, nz } = chunkGrid(this.room, FAB_CHUNK_M)
    const mats: number[][] = Array.from({ length: nx * nz }, () => [])
    const cols: number[][] = Array.from({ length: nx * nz }, () => [])
    const shades = ['#e4e8ed', '#dbe1e7', '#eef1f4', '#d4dbe3', '#e8ecf0'].map((c) => new THREE.Color(c))
    const efemColor = new THREE.Color('#f1f4f7')
    const stockerColor = new THREE.Color('#cdd7e2')
    const columnColor = new THREE.Color('#eceff3')
    const bumperColor = new THREE.Color('#e4c22a')
    const tint = new THREE.Color(LITHO_TINT)
    const m = new THREE.Matrix4()
    const q = new THREE.Quaternion()
    const p = new THREE.Vector3()
    const s = new THREE.Vector3()
    const c = new THREE.Color()
    const put = (x: number, y: number, z: number, sx: number, sy: number, sz: number, color: THREE.Color, litho: boolean) => {
      m.compose(p.set(x, y, z), q, s.set(sx, sy, sz))
      const k = chunkIndex(this.room, FAB_CHUNK_M, x, z)
      for (let i = 0; i < 16; i++) mats[k].push(m.elements[i])
      c.copy(color)
      if (litho) c.multiply(tint)
      cols[k].push(c.r, c.g, c.b)
    }
    for (const t of this.tools) {
      put(t.x, t.h / 2, t.z, t.hx * 2, t.h, t.hz * 2, t.v.kind === 'stocker' ? stockerColor : shades[t.v.shade], t.litho)
      if (!t.f || !t.efem) continue
      const e = t.efem
      const [x, z] = this.at(t, t.f.half + e.depth / 2, (e.lo + e.hi) / 2)
      const along = t.f.ux !== 0
      put(x, e.he / 2, z, along ? e.depth : e.hi - e.lo, e.he, along ? e.hi - e.lo : e.depth, efemColor, t.litho)
    }
    for (let i = 0; i < columns.length; i += 2) {
      const litho = inZone(columns[i], columns[i + 1])
      put(columns[i], FAB_CEIL_M / 2, columns[i + 1], COLUMN_M, FAB_CEIL_M, COLUMN_M, columnColor, litho)
      put(columns[i], 0.15, columns[i + 1], COLUMN_M + 0.14, 0.3, COLUMN_M + 0.14, bumperColor, false)
    }
    // 서비스 체이스 벽(천장까지) · 통로 가운데 장비 몸체
    const wallColor = new THREE.Color('#dde2e8')
    for (let i = 0; i < walls.length; i += 4) put(walls[i], FAB_CEIL_M / 2, walls[i + 1], walls[i + 2], FAB_CEIL_M, walls[i + 3], wallColor, inZone(walls[i], walls[i + 1]))
    const fillColors = ['#eef1f4', '#e3e8ee', '#77818e', '#cfd6de', '#e8ecf0'].map((h) => new THREE.Color(h))
    for (let i = 0; i < aisle.length; i += FILL_STRIDE) {
      const [len, h, w] = FILL_SIZE[aisle[i + 3]]
      put(aisle[i], h / 2, aisle[i + 1], aisle[i + 2] ? len : w, h, aisle[i + 2] ? w : len, fillColors[aisle[i + 3]], aisle[i + 4] === 1)
    }
    for (let k = 0; k < mats.length; k++) {
      const n = mats[k].length / 16
      if (n === 0) continue
      const mesh = new THREE.InstancedMesh(geo, mat, n)
      mesh.instanceMatrix.array.set(mats[k])
      mesh.instanceColor = new THREE.InstancedBufferAttribute(new Float32Array(cols[k]), 3)
      // 인스턴스 전체를 감싸는 경계 구 — three.js 가 화면 밖 묶음을 거르고, update 가 안개 밖 묶음을 숨긴다
      mesh.computeBoundingSphere()
      mesh.matrixAutoUpdate = false
      this.chunks.push(mesh)
      this.group.add(mesh)
    }
  }

  /** 천장(FFU 격자) · 노광 구역 노란 천장 · 벽 · 바닥 덧칠(노광 구역 바닥 · 베이 간 통로 선) */
  private buildShell(zones: Rect[], interbays: Rect[]) {
    const { room, opts } = this
    const ceilTex = ceilingTexture()
    this.textures.push(ceilTex)
    const ceilUv = (x: number, z: number): [number, number] => [(x - room.minX) / CEIL_MODULE_M, (z - room.minZ) / CEIL_MODULE_M]
    // 천장은 아래에서만 보인다(날아올라 내려다볼 때는 가리지 않는다). 빛을 내는 판이라 빛 계산 없는 재질
    const ceiling = new Flats()
    ceiling.quad(room, FAB_CEIL_M, false, ceilUv)
    this.group.add(new THREE.Mesh(ceiling.geometry(), new THREE.MeshBasicMaterial({ map: ceilTex })))
    if (zones.length > 0) {
      const amber = new Flats()
      const half = CEIL_MODULE_M / 2
      for (const z of zones) {
        // 천장 칸 경계에 맞춘다
        const snap = (v: number, min: number, up: boolean) => min + (up ? Math.ceil((v - min) / half) : Math.floor((v - min) / half)) * half
        amber.quad(
          {
            minX: Math.max(room.minX, snap(z.minX, room.minX, false)),
            maxX: Math.min(room.maxX, snap(z.maxX, room.minX, true)),
            minZ: Math.max(room.minZ, snap(z.minZ, room.minZ, false)),
            maxZ: Math.min(room.maxZ, snap(z.maxZ, room.minZ, true)),
          },
          FAB_CEIL_M - 0.02,
          false,
          ceilUv,
        )
      }
      this.group.add(new THREE.Mesh(amber.geometry(), new THREE.MeshBasicMaterial({ map: ceilTex, color: '#ffe680' })))
    }

    // 벽: 안쪽에서만 보인다
    const wallTex = wallTexture()
    this.textures.push(wallTex)
    const wp: number[] = []
    const wn: number[] = []
    const wuv: number[] = []
    const wi: number[] = []
    const wall = (ax: number, az: number, bx: number, bz: number, nx: number, nz: number) => {
      const base = wp.length / 3
      const u = Math.hypot(bx - ax, bz - az) / WALL_PANEL_M
      wp.push(ax, 0, az, bx, 0, bz, bx, FAB_CEIL_M, bz, ax, FAB_CEIL_M, az)
      wuv.push(0, 0, u, 0, u, 1, 0, 1)
      for (let i = 0; i < 4; i++) wn.push(nx, 0, nz)
      wi.push(base, base + 1, base + 2, base, base + 2, base + 3)
    }
    wall(room.minX, room.minZ, room.maxX, room.minZ, 0, 1)
    wall(room.maxX, room.maxZ, room.minX, room.maxZ, 0, -1)
    wall(room.minX, room.maxZ, room.minX, room.minZ, 1, 0)
    wall(room.maxX, room.minZ, room.maxX, room.maxZ, -1, 0)
    const wg = new THREE.BufferGeometry()
    wg.setAttribute('position', new THREE.Float32BufferAttribute(wp, 3))
    wg.setAttribute('normal', new THREE.Float32BufferAttribute(wn, 3))
    wg.setAttribute('uv', new THREE.Float32BufferAttribute(wuv, 2))
    wg.setIndex(wi)
    this.group.add(new THREE.Mesh(wg, new THREE.MeshLambertMaterial({ map: wallTex })))

    // 바닥 덧칠: 바닥과 같은 타일 무늬에 색만 — 노광 구역(노란 조명) · 베이 간 통로 가장자리 노란 선
    const floorTex = fabFloorTexture()
    this.textures.push(floorTex)
    const floorUv = (x: number, z: number): [number, number] => [(x - opts.floorOrigin.x) / opts.floorTileM, (opts.floorOrigin.z - z) / opts.floorTileM]
    const over = new Flats()
    for (const z of zones) over.quad(z, 0.002, true, floorUv, lin(LITHO_TINT))
    const line = lin('#e3bd1c')
    for (const b of interbays) {
      for (const z of [b.minZ - 1.2, b.maxZ + 1.2]) over.quad({ minX: b.minX, maxX: b.maxX, minZ: z - 0.06, maxZ: z + 0.06 }, 0.004, true, floorUv, line)
    }
    /** 사각형 테두리 선(폭 w) */
    const outline = (r: Rect, w: number) => {
      over.quad({ minX: r.minX, maxX: r.maxX, minZ: r.minZ, maxZ: r.minZ + w }, 0.004, true, floorUv, line)
      over.quad({ minX: r.minX, maxX: r.maxX, minZ: r.maxZ - w, maxZ: r.maxZ }, 0.004, true, floorUv, line)
      over.quad({ minX: r.minX, maxX: r.minX + w, minZ: r.minZ + w, maxZ: r.maxZ - w }, 0.004, true, floorUv, line)
      over.quad({ minX: r.maxX - w, maxX: r.maxX, minZ: r.minZ + w, maxZ: r.maxZ - w }, 0.004, true, floorUv, line)
    }
    // 벽 따라 걷는 길 선(로드포트 앞 이재 구역 테두리는 자세한 칸에 — toolDetail)
    outline({ minX: room.minX + 1.8, maxX: room.maxX - 1.8, minZ: room.minZ + 1.8, maxZ: room.maxZ - 1.8 }, 0.1)
    const mat = new THREE.MeshLambertMaterial({ map: floorTex, vertexColors: true, polygonOffset: true, polygonOffsetFactor: -1, polygonOffsetUnits: -2 })
    this.group.add(new THREE.Mesh(over.geometry(), mat))
  }

  /** 카메라 자리에 따라 자세한 칸을 켜고 끈다(FAB_DETAIL_M 안만). 처음 켜는 칸은 그때 만든다 */
  update(cam: THREE.Vector3, fogFar: number) {
    // 상자 묶음: 안개 끝(+ 여유)보다 먼 묶음은 숨긴다. 화면 밖 묶음은 three.js 가 경계 구로 거른다
    let shown = 0
    for (const mesh of this.chunks) {
      const b = mesh.boundingSphere!
      mesh.visible = sphereInRange(b.center.x, b.center.y, b.center.z, b.radius, cam.x, cam.y, cam.z, fogFar + FOG_MARGIN_M)
      if (mesh.visible) shown++
    }
    this.shownChunks = shown
    const dy = Math.max(0, cam.y - FAB_CEIL_M)
    const on2 = this.detailM * this.detailM
    const off2 = (this.detailM + DETAIL_HYST_M) ** 2
    let cellsOn = 0
    // 한 번에 칸 2개까지만 새로 만든다(처음 다가갈 때 한 프레임이 길어지지 않게 — 나머지는 다음 프레임)
    let budget = 2
    for (const cell of this.cells) {
      if (cell.tools.length + cell.spots.length + cell.columns.length + cell.buffers.length + cell.fillers.length + cell.fixtures.length + cell.extra.length === 0) continue
      const on = rectDist2(cell.rect, cam.x, cam.z) + dy * dy <= (cell.on ? off2 : on2)
      if (on && (cell.on || cell.mesh || budget > 0)) cellsOn++
      if (on === cell.on) continue
      if (on && !cell.mesh && budget-- <= 0) continue
      cell.on = on
      if (on && !cell.mesh) {
        cell.mesh = this.buildCell(cell)
        this.group.add(cell.mesh)
        this.builtCells++
      }
      if (cell.mesh) cell.mesh.visible = on
    }
    this.shownCells = cellsOn
  }

  private buildCell(cell: Cell): THREE.Mesh {
    const q = new Quads()
    for (const i of cell.tools) this.toolDetail(q, this.tools[i])
    const { railW, railH } = this.opts
    const s = this.spots
    for (const i of cell.spots) {
      const x = s[i]
      const y = s[i + 1]
      const z = s[i + 2]
      const ux = s[i + 3]
      const uz = s[i + 4]
      if (s[i + 5] === SPOT_HANGER) {
        // 걸이: 레일 위 가로대 + 천장까지 막대 2개
        const top = y + railH / 2
        q.box(x, top + 0.025, z, 0.08, 0.05, 0.56, ux, uz, C.bracket, NO_BOTTOM)
        const len = FAB_CEIL_M - top - 0.05
        for (const side of [-0.24, 0.24]) q.box(x - uz * side, top + 0.05 + len / 2, z + ux * side, 0.03, len, 0.03, ux, uz, C.rod, SIDES)
      } else q.box(x, y, z, 0.05, railH + 0.03, railW + 0.03, ux, uz, C.joint, PY | NY | PZ | NZ)
    }
    // 기둥 셋 중 하나에 소화기 함(빨강)과 표지
    for (const i of cell.columns) {
      if ((i / 2) % 3 !== 0) continue
      q.box(this.columns[i] + COLUMN_M / 2 + 0.07, 1.2, this.columns[i + 1], 0.14, 0.55, 0.3, 1, 0, C.red, NO_BOTTOM | NY)
      q.box(this.columns[i] + COLUMN_M / 2 + 0.008, 1.75, this.columns[i + 1], 0.016, 0.2, 0.2, 1, 0, C.white, PX)
    }
    for (const i of cell.buffers) this.bufferDetail(q, i)
    for (const i of cell.fillers) this.fillerDetail(q, i)
    for (const i of cell.fixtures) this.fixtureDetail(q, i)
    for (const f of cell.extra) f(q)
    const mesh = new THREE.Mesh(q.geometry(), this.detailMat)
    mesh.matrixAutoUpdate = false
    return mesh
  }

  /** 장비 한 대의 자세한 부분: 받침 테 · 패널 이음 · 지붕 부속 · 덕트 · EFEM(창 · 표지판 · 로드포트) · 표시등 */
  private toolDetail(q: Quads, t: Tool) {
    const ux = t.f?.ux ?? 1
    const uz = t.f?.uz ?? 0
    const hu = t.f?.half ?? t.hx
    const hl = t.f?.halfLat ?? t.hz
    const h = t.h
    const yellow = t.litho
    const tone = (c: RGB): RGB => (yellow ? [c[0], c[1] * 0.96, c[2] * 0.8] : c)
    /** 로컬(앞 lu · 높이 y · 옆 lv) 중심의 상자 */
    const lb = (lu: number, y: number, lv: number, su: number, sy: number, sv: number, c: RGB, mask = NO_BOTTOM, ao = 0) =>
      q.box(t.x + ux * lu - uz * lv, y, t.z + uz * lu + ux * lv, su, sy, sv, ux, uz, c, mask, ao)
    const stocker = t.v.kind === 'stocker'
    lb(0, 0.06, 0, hu * 2 + 0.06, 0.12, hl * 2 + 0.06, C.plinth, SIDES)
    lb(0, h * 0.56, 0, hu * 2 + 0.02, 0.03, hl * 2 + 0.02, tone(C.seam), SIDES)
    if (stocker) lb(0, h * 0.28, 0, hu * 2 + 0.02, 0.03, hl * 2 + 0.02, C.seam, SIDES)
    // 세로 패널 이음: 뒤 · 앞(EFEM 위) · 양 옆
    const e = t.efem
    const frontFrom = e ? e.he + 0.03 : 0.12
    const n = Math.max(2, Math.round((hl * 2) / 1.2))
    for (let k = 1; k < n; k++) {
      const lat = -hl + (k * hl * 2) / n
      lb(-hu - 0.006, h / 2 + 0.06, lat, 0.012, h - 0.12, 0.03, tone(C.seam), NX)
      if (h - frontFrom > 0.25) lb(hu + 0.006, (h + frontFrom) / 2, lat, 0.012, h - frontFrom, 0.03, tone(C.seam), PX)
    }
    lb(0, h / 2 + 0.06, hl + 0.006, 0.03, h - 0.12, 0.012, tone(C.seam), PZ)
    lb(0, h / 2 + 0.06, -hl - 0.006, 0.03, h - 0.12, 0.012, tone(C.seam), NZ)
    if (stocker && h > 3) lb(hu + 0.008, h * 0.62, 0, 0.016, h * 0.3, hl, C.glass, PX)
    if (t.v.topUnit && !stocker) lb(-hu * 0.2, h + 0.14, hl * 0.25, hu, 0.28, hl * 0.9, tone(C.topUnit), NO_BOTTOM, 0.2)
    if (t.duct) lb(-hu * 0.45, (h + FAB_CEIL_M) / 2, -hl * 0.5, 0.36, FAB_CEIL_M - h, 0.36, tone(C.duct), SIDES)
    if (e && t.f) {
      // 로드포트 앞 OHT 이재 구역(들어가지 않는 자리) 바닥 테두리 선
      const a = this.at(t, hu + e.depth + 0.05, e.lo)
      const b = this.at(t, t.f.portDist + 0.75, e.hi)
      const x0 = Math.min(a[0], b[0])
      const x1 = Math.max(a[0], b[0])
      const z0 = Math.min(a[1], b[1])
      const z1 = Math.max(a[1], b[1])
      q.box((x0 + x1) / 2, 0.004, z0 + 0.03, x1 - x0, 0, 0.06, 1, 0, LINE, PY)
      q.box((x0 + x1) / 2, 0.004, z1 - 0.03, x1 - x0, 0, 0.06, 1, 0, LINE, PY)
      q.box(x0 + 0.03, 0.004, (z0 + z1) / 2, 0.06, 0, z1 - z0 - 0.12, 1, 0, LINE, PY)
      q.box(x1 - 0.03, 0.004, (z0 + z1) / 2, 0.06, 0, z1 - z0 - 0.12, 1, 0, LINE, PY)
    }
    // 표시등 자리: EFEM 지붕 앞 모서리(없으면 몸체 지붕)
    let lightU = hu - 0.14
    let lightV = hl - 0.18
    let lightY = h
    if (e) {
      const uf = hu + e.depth
      const mid = (e.lo + e.hi) / 2
      const wl = e.hi - e.lo
      lightU = uf - 0.14
      lightV = e.hi - 0.18
      lightY = e.he
      lb(hu + e.depth / 2, 0.06, mid, e.depth + 0.04, 0.12, wl + 0.04, C.plinth, SIDES)
      lb(hu + e.depth / 2, e.he + 0.015, mid, e.depth + 0.02, 0.03, wl + 0.02, tone(C.seam), NO_BOTTOM)
      if (wl > 0.6) lb(uf + 0.008, e.he - 0.32, mid, 0.016, 0.16, wl - 0.3, C.glass, PX)
      // 표지판(글자 없음)
      lb(uf + 0.008, e.he - 0.12, e.lo + 0.4, 0.016, 0.1, 0.5, ACCENTS[t.v.accent], PX)
      for (const lp of t.f!.lats) {
        // 로드포트: 받침 상자 + FOUP 를 놓는 판 + 문
        lb(uf + 0.2, 0.4, lp, 0.4, 0.8, 0.46, tone(C.cabinet), PX | PY | PZ | NZ, 0.25)
        lb(uf + 0.33, PORT_TOP_M - 0.03, lp, 0.66, 0.06, 0.52, C.stage, PX | PY | PZ | NZ)
        lb(uf + 0.008, 1.2, lp, 0.016, 0.52, 0.42, C.door, PX)
      }
    }
    // 표시등(위에서부터 빨강 · 노랑 · 초록, 켜진 칸만 밝게)
    lb(lightU, lightY + 0.08, lightV, 0.03, 0.16, 0.03, C.pole, SIDES)
    for (let k = 0; k < 3; k++) {
      const c = LIGHTS[k]
      lb(lightU, lightY + 0.195 + k * 0.07, lightV, 0.07, 0.07, 0.07, t.v.light === k ? c : dim(c, 0.28), k === 2 ? NO_BOTTOM : SIDES)
    }
    if (e) {
      // 비상 정지(EMO) 단추: 노란 판 위 빨간 단추
      const uf = hu + e.depth
      lb(uf + 0.008, 1.25, e.hi - 0.12, 0.016, 0.1, 0.1, C.safety, PX)
      lb(uf + 0.025, 1.25, e.hi - 0.12, 0.03, 0.05, 0.05, C.red, NO_BOTTOM | NY)
    }
    if (t.wallU === null) return
    const wu = t.wallU
    if (t.rackTo > 0) {
      // 다음 장비까지: 케이블 트레이 + 색 배관 3줄(장비 위) · 배기 주 덕트(체이스 쪽) · 천장 걸이 · 장비로 내려오는 배관
      const dn = t.rackTo
      const run = PX | NX | PY | NY
      lb(wu + 0.9, RACK_Y + 0.14, dn / 2, 0.45, 0.05, dn, C.tray, run)
      for (let k = 0; k < 3; k++) lb(wu + 0.9 + (k - 1) * 0.15, RACK_Y, dn / 2, 0.07, 0.07, dn, PIPES[(t.v.accent + k) % PIPES.length], PX | NX | NY)
      lb(wu - 0.7, RACK_Y - 0.15, dn / 2, 0.5, 0.4, dn, tone(C.duct), run)
      lb(wu + 0.9, (RACK_Y + 0.165 + FAB_CEIL_M) / 2, 0, 0.03, FAB_CEIL_M - RACK_Y - 0.165, 0.03, C.rod, SIDES)
      if (h < RACK_Y - 0.3) lb(wu + 0.9, (h + RACK_Y) / 2, 0, 0.06, RACK_Y - h, 0.06, PIPES[t.v.accent % PIPES.length], SIDES)
    }
    if (t.gap) {
      const at = t.gap.at
      if ((t.hash >>> 3) & 1) {
        // 체이스로 들어가는 문(양쪽 면) + 작은 창
        lb(wu + 0.066, 1.05, at, 0.012, 2.1, 1.0, C.door, PX)
        lb(wu + 0.074, 1.5, at, 0.012, 0.5, 0.4, C.glass, PX)
        lb(wu - 0.066, 1.05, at, 0.012, 2.1, 1.0, C.door, NX)
      } else {
        // 아래쪽 환기 그릴(리턴 에어)
        const w = Math.min(t.gap.w - 0.3, 1.2)
        lb(wu + 0.066, 0.45, at, 0.012, 0.6, w, C.grille, PX)
        for (let k = 0; k < 3; k++) lb(wu + 0.072, 0.3 + k * 0.15, at, 0.012, 0.03, w - 0.1, C.slat, PX)
      }
    }
  }

  /** 표시등 한 개(장면 좌표, 축에 맞춤) */
  private stack(q: Quads, x: number, y: number, z: number, light: number) {
    q.box(x, y + 0.08, z, 0.03, 0.16, 0.03, 1, 0, C.pole, SIDES)
    for (let k = 0; k < 3; k++) q.box(x, y + 0.195 + k * 0.07, z, 0.07, 0.07, 0.07, 1, 0, light === k ? LIGHTS[k] : dim(LIGHTS[k], 0.28), k === 2 ? NO_BOTTOM : SIDES)
  }

  /** 보관 선반 한 개(레일 아래 UTB · 레일 옆 STB): 선반 판 + 천장에서 내려온 띠 2개 + (일부) FOUP */
  private bufferDetail(q: Quads, i: number) {
    const b = this.buffers
    const x = b[i]
    const y = b[i + 1]
    const z = b[i + 2]
    const ux = b[i + 3]
    const uz = b[i + 4]
    const under = b[i + 5] === 0
    const len = FAB_CEIL_M - y
    q.box(x, y - 0.02, z, 0.5, 0.04, under ? 0.8 : 0.46, ux, uz, C.shelf, PY | NY | PZ | NZ)
    if (under) {
      // 차량 몸체(폭 0.6) 바깥으로 비켜서 내려온다
      for (const s of [-0.38, 0.38]) q.box(x - uz * s, y + len / 2, z + ux * s, 0.05, len, 0.006, ux, uz, C.rod, PZ | NZ)
    } else for (const s of [-0.2, 0.2]) q.box(x + ux * s, y + len / 2, z + uz * s, 0.03, len, 0.006, ux, uz, C.rod, PZ | NZ)
    if (b[i + 6]) q.box(x, y + 0.165, z, 0.39, 0.33, 0.34, ux, uz, C.foup, NO_BOTTOM)
  }

  /** 빈 바닥 채움 물건: 통로(계측 · 세정 벤치 · FOUP 선반 · 작업대 · 검사 — 몸체는 상자 인스턴스) · 체이스(펌프 · 칠러 · 가스 캐비닛 · 분전반) */
  private fillerDetail(q: Quads, i: number) {
    const f = this.fillers
    const x = f[i]
    const z = f[i + 1]
    const ux = f[i + 2] ? 1 : 0
    const uz = f[i + 2] ? 0 : 1
    const kind = f[i + 3]
    const yellow = f[i + 4] === 1
    const tone = (c: RGB): RGB => (yellow ? [c[0], c[1] * 0.96, c[2] * 0.8] : c)
    const lb = (lu: number, y: number, lv: number, su: number, sy: number, sv: number, c: RGB, mask = NO_BOTTOM, ao = 0) =>
      q.box(x + ux * lu - uz * lv, y, z + uz * lu + ux * lv, su, sy, sv, ux, uz, c, mask, ao)
    const h2 = hash2(Math.round(x * 10), Math.round(z * 10))
    const light = h2 % 9 === 0 ? 1 : 0
    const ceil = FAB_CEIL_M
    if (kind >= 5) {
      const [L, H, W] = CHASE_SIZE[kind - 5]
      const body = [C.pump, C.white, C.cream, C.panel][kind - 5]
      lb(0, H / 2, 0, L, H, W, tone(body), NO_BOTTOM, 0.25)
      if (kind === 5) {
        lb(-L / 4, H + 0.1, 0, 0.4, 0.2, 0.4, C.pole, NO_BOTTOM)
        lb(L / 4, (H + ceil) / 2, 0, 0.1, ceil - H, 0.1, PIPES[4], SIDES)
      } else if (kind === 6) lb(0, H * 0.55, W / 2 + 0.008, L - 0.2, H * 0.5, 0.016, C.slat, PZ)
      else if (kind === 7) {
        lb(0, 1.5, W / 2 + 0.008, 0.4, 0.4, 0.016, C.glass, PZ)
        lb(-L / 4, 1.0, W / 2 + 0.008, 0.2, 0.2, 0.016, C.safety, PZ)
        lb(0, (H + ceil) / 2, 0, 0.25, ceil - H, 0.25, C.duct, SIDES)
      } else {
        lb(0, H / 2, W / 2 + 0.008, 0.02, H - 0.2, 0.016, C.slat, PZ)
        lb(-0.5, 1.7, W / 2 + 0.008, 0.06, 0.06, 0.016, LIGHTS[0], PZ)
        lb(-0.35, 1.7, W / 2 + 0.008, 0.06, 0.06, 0.016, LIGHTS[2], PZ)
        lb(0, (H + ceil) / 2, 0, 0.08, ceil - H, 0.08, C.tray, SIDES)
      }
      return
    }
    const [L, H, W] = FILL_SIZE[kind]
    if (kind !== 2 && kind !== 3) lb(0, 0.06, 0, L + 0.06, 0.12, W + 0.06, C.plinth, SIDES)
    if (kind === 0) {
      // 계측 장비: 창 · 조작 화면 · 표지판 · 표시등
      lb(0, 1.2, W / 2 + 0.008, 1.2, 0.5, 0.016, C.glass, PZ)
      lb(L / 2 - 0.3, 1.2, W / 2 + 0.06, 0.05, 0.3, 0.1, C.pole, SIDES)
      lb(L / 2 - 0.3, 1.45, W / 2 + 0.12, 0.5, 0.34, 0.05, C.screen, NO_BOTTOM | NY)
      lb(-L / 2 + 0.4, 1.55, W / 2 + 0.008, 0.5, 0.1, 0.016, ACCENTS[h2 % 4], PZ)
      this.stack(q, x + ux * (-L / 2 + 0.15) + uz * (W / 2 - 0.15), H, z + uz * (-L / 2 + 0.15) - ux * (W / 2 - 0.15), light)
    } else if (kind === 1) {
      // 세정 벤치: 작업 면 · 뒤 벽과 덮개 · 앞 노란 띠 · 배기 덕트
      lb(0, H + 0.015, 0.05, L - 0.2, 0.03, W - 0.3, C.stage, NO_BOTTOM)
      lb(0, (H + 2.2) / 2, -W / 2 + 0.06, L, 2.2 - H, 0.12, tone(C.white), NO_BOTTOM)
      lb(0, 2.29, 0, L, 0.18, W, tone(C.white), NO_BOTTOM | NY)
      lb(0, 0.3, W / 2 + 0.008, L, 0.08, 0.016, C.safety, PZ)
      lb(0, (2.38 + ceil) / 2, -W / 4, 0.4, ceil - 2.38, 0.4, tone(C.duct), SIDES)
    } else if (kind === 2) {
      // FOUP 선반(양쪽 3단)
      for (const y of [0.45, 1.0, 1.55]) {
        lb(0, y - 0.18, 0, L, 0.03, W + 0.66, C.shelf, PY | NY | PZ | NZ)
        for (const side of [-1, 1]) for (let k = 0; k < 4; k++) if ((h2 >>> (k + (side > 0 ? 4 : 0) + Math.round(y * 4))) & 1) lb(-0.9 + k * 0.6, y, side * 0.45, 0.39, 0.33, 0.28, C.foup, PX | NX | PY | (side > 0 ? PZ : NZ))
      }
    } else if (kind === 3) {
      // 작업대: 가림판 · 화면 2개 · 자판
      lb(0, H + 0.25, -W / 2 + 0.03, L, 0.5, 0.04, C.partition, NO_BOTTOM)
      for (const s of [-0.4, 0.4]) {
        lb(s, H + 0.22, -W / 2 + 0.15, 0.5, 0.32, 0.04, C.screen, NO_BOTTOM)
        lb(s, H + 0.012, 0.1, 0.4, 0.024, 0.14, C.stage, NO_BOTTOM)
      }
    } else {
      // 검사 장비: 창 · 패널 이음 · 배기 덕트 · 표시등
      lb(0, 1.35, W / 2 + 0.008, 1.0, 0.6, 0.016, C.glass, PZ)
      lb(0, H * 0.5, 0, L + 0.02, 0.03, W + 0.02, tone(C.seam), SIDES)
      lb(-L / 4, (H + ceil) / 2, -W / 4, 0.36, ceil - H, 0.36, tone(C.duct), SIDES)
      this.stack(q, x + ux * (L / 2 - 0.15) + uz * (W / 2 - 0.15), H, z + uz * (L / 2 - 0.15) - ux * (W / 2 - 0.15), light)
    }
  }

  /** 벽 설비(번호 해시로 고름): 소화전 함 · 분전반 · 비상 샤워/세안기 · 패스 박스 */
  private fixtureDetail(q: Quads, i: number) {
    const f = this.fixtures
    this.wallItem(q, f[i], f[i + 1], f[i + 2], f[i + 3], hash2(f[i + 4], 7) % 4)
  }

  private wallItem(q: Quads, x: number, z: number, ux: number, uz: number, kind: number) {
    const lb = (lu: number, y: number, lv: number, su: number, sy: number, sv: number, c: RGB, mask = NO_BOTTOM, ao = 0) =>
      q.box(x + ux * lu - uz * lv, y, z + uz * lu + ux * lv, su, sy, sv, ux, uz, c, mask, ao)
    if (kind === 0) {
      lb(0.11, 1.15, 0, 0.22, 0.9, 0.7, C.red, NO_BOTTOM | NY)
      lb(0.228, 1.15, 0, 0.016, 0.6, 0.4, C.steel, PX)
      lb(0.008, 2.0, 0, 0.016, 0.25, 0.25, C.red, PX)
    } else if (kind === 1) {
      lb(0.15, 1.05, 0, 0.3, 2.0, 1.0, C.panel, NO_BOTTOM, 0.2)
      lb(0.308, 1.05, 0, 0.016, 1.8, 0.02, C.slat, PX)
      lb(0.15, (2.05 + FAB_CEIL_M) / 2, 0.3, 0.08, FAB_CEIL_M - 2.05, 0.08, C.tray, SIDES)
    } else if (kind === 2) {
      // 비상 샤워(기둥 · 팔 · 머리) + 세안기 + 초록 표지
      lb(0.45, 1.15, 0, 0.08, 2.3, 0.08, C.safety, SIDES)
      lb(0.25, 2.3, 0, 0.5, 0.06, 0.06, C.safety, NO_BOTTOM | NY)
      lb(0.45, 2.22, 0, 0.3, 0.05, 0.3, C.safety, NO_BOTTOM | NY)
      lb(0.45, 1.0, 0.25, 0.3, 0.08, 0.3, C.safety, NO_BOTTOM | NY)
      lb(0.008, 2.0, -0.5, 0.016, 0.35, 0.35, C.green, PX)
    } else {
      lb(0.15, 1.25, 0, 0.3, 0.8, 0.8, C.steel, NO_BOTTOM | NY)
      lb(0.308, 1.25, 0, 0.016, 0.5, 0.5, C.glass, PX)
    }
  }

  /** 출입구(−X 벽): 에어 샤워 부스(문 · 창 · 표지 · 분사구 띠) · 옆 갱의실 창 · 패스 박스 */
  private gateDetail(q: Quads, x: number, z: number) {
    const lb = (lu: number, y: number, lv: number, su: number, sy: number, sv: number, c: RGB, mask = NO_BOTTOM, ao = 0) => q.box(x + lu, y, z + lv, su, sy, sv, 1, 0, c, mask, ao)
    lb(0.9, 1.35, 0, 1.8, 2.7, 3.0, C.white, NO_BOTTOM, 0.2)
    lb(1.808, 1.05, 0, 0.016, 2.1, 1.1, C.door, PX)
    lb(1.816, 1.5, 0, 0.016, 0.6, 0.5, C.glass, PX)
    lb(1.808, 2.45, 0, 0.016, 0.25, 0.9, C.green, PX)
    for (const s of [-1.1, 1.1]) lb(1.808, 1.3, s, 0.016, 2.0, 0.12, C.slat, PX)
    lb(0.01, 1.6, 4.2, 0.016, 1.0, 3.6, C.glass, PX)
    lb(0.016, 1.6, 4.2, 0.016, 1.0, 0.05, C.steel, PX)
    this.wallItem(q, x, z - 2.8, 1, 0, 3)
  }

  /** 무늬(텍스처)를 내려놓는다 — 도형 · 재질은 엔진 dispose 가 장면을 돌며 치운다 */
  dispose() {
    for (const t of this.textures) t.dispose()
  }
}
