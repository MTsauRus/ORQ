// DSH-531 3D 견학 모드 엔진(three.js). 장면은 레일 · 실시간 OHT · 시연 정거장(map3d stations — 바닥 칸 · 받침대)과 이재(FOUP 집기 · 놓기)다.
// 주변: 클린룸 바닥 타일 무늬 · 장비(map3d equipment 자리 · 크기 · 높이의 상자, 2026-11-14 다시 넣음). 맵 포트 전체는 그리지 않는다.
// 2026-11-16: TOUR_FAB_DECOR 가 켜져 있으면 주변을 클린룸 꾸밈(fabDecor.ts — FFU 천장 · 벽 · 기둥 · 장비 EFEM/로드포트 · 레일 걸이)으로 그린다.
// 이재 진행은 transfer.ts 의 TransferSource(장비 상태 API MAIN 상태)가 낸다.
// 자유 시점(마인크래프트식 걷기 · 점프 · 날기, 마우스 시야) · 위에서 보기 · 차량 따라 타기. 5,000대도 빠르게: 모두 인스턴스로 그린다(그리기 호출 10번 안팎).
//   - 레일: 경로 구간마다 납작한 상자(인스턴스 1) — map3d 의 높이 · 곡선 그대로
//   - OHT LOD: 가까이(흰 하우징 · 레일 아래 대차 · 목 · 앞 센서 · 상태 색 띠, nearMax 대) · 중간(몸체 + 띠) · 멀리(회색 상자)
//   - 차량 색 = 전체 관제 지도와 같은 관제 색(vehicleColor). 가까이 · 중간은 몸체 띠에만. 멀리는 상태 색 없이 회색(사용자 결정 2026-11-14)
// 차량은 setVehicles 로 받고(가벼우면 매 프레임, 무거우면 워커 프레임마다 초당 약 30번 — TourPage), 계산 자리 사이를 레일 위로 이어
// 매 프레임 그린다(vehiclePlacer.ts — 직선 부드럽게 · 창 전환 뒤 따라잡기 없음, 2026-11-15). 객체는 처음에 만들고 다시 쓴다.
import * as THREE from 'three'
import { mergeGeometries } from 'three/examples/jsm/utils/BufferGeometryUtils.js'
import { RoundedBoxGeometry } from 'three/examples/jsm/geometries/RoundedBoxGeometry.js'

import type { VehiclePosition } from '../position/model.ts'
import { vehicleColor } from '../position/style.ts'
import { TOUR_BEACON_BLINK_HZ, beaconLit, beaconOn } from './beacon.ts'
import { FabDecor, fabFloorTexture } from './fabDecor.ts'
import { DEFAULT_LOD, assignLod, followYaw, poseOf, sceneOf, type LodConfig, type Map3dIndex, type Pose3, type YawFollow } from './map3d.ts'
import { QualityStepper, TOUR_QUALITY_DETAIL_M, TOUR_QUALITY_PIXEL_RATIO } from './quality.ts'
import type { TransferSource } from './transfer.ts'
import { VehiclePlacer, type DrawSlot } from './vehiclePlacer.ts'

// ---- 레일 · OHT 실제 모양(공개 자료 기준 근사) ----
// 실제 OHT: 천장에 매단 상자 모양 레일 안을 주행부가 달리고, 그 아래 목으로 몸체(호이스트 · 그리퍼가 들어 있고 FOUP 를 통째로 안에 싣는 하우징)가
// 매달린다. 12인치 FOUP 차량은 천장에서 차량 바닥까지 약 1,100 mm(Getech OHT 사양). 몸체는 흰 덮개, 앞에 장애물 센서.
/** 레일 단면(m): 폭 · 높이 — 주행부가 안에 들어가는 상자 레일 */
/**
 * 견학 3D 그리기 횟수: -1 이면 가변(화면 주사율대로 — 120 Hz 면 초당 120번), 양수면 초당 그 횟수로 고정(예: 60).
 * 노트북 내장 GPU 에서 3D 가 GPU 를 다 쓰면 고정으로 낮춘다. 사용자 결정으로 가변(2026-11-16). 바꾸려면 이 값만.
 */
export const TOUR_MAX_FPS = -1
/** 기기 목록(드롭다운)이 열려 있는 동안의 그리기 횟수(-1 이면 TOUR_MAX_FPS 그대로, 양수면 그 횟수로 고정) */
export const TOUR_LIST_FPS = -1
/** 자동 품질이 기준으로 삼는 초당 그리기 횟수(가변일 때 — 이보다 느리면 한 단계 낮춘다) */
const QUALITY_BUDGET_FPS = 60
/** 초당 횟수 → 그리기 간격(ms). 0 이하(-1)면 0 = 고정 없음 */
const capMs = (fps: number) => (fps > 0 ? 1000 / fps : 0)
/**
 * 클린룸 꾸밈(fabDecor.ts — 타공 바닥 · FFU 천장 · 벽 · 기둥 · 장비 EFEM/로드포트/표시등 · 레일 걸이 · 노광 구역)을 그릴지.
 * false 면 예전 그대로(바닥 무늬 + 장비 상자). 실행 중에는 TourEngine.setFabDecor 로 바꾼다
 */
export const TOUR_FAB_DECOR = true

const RAIL_W = 0.26
const RAIL_H = 0.16
/** 목 높이 · 몸체(길이 · 높이 · 폭, m) */
const NECK_H = 0.12
const BODY: [number, number, number] = [0.9, 0.75, 0.6]
/** 레일 중심 아래로 몸체 중심을 내리는 거리(m): 레일 절반 + 목 + 몸체 절반 */
const VEHICLE_DROP_M = RAIL_H / 2 + NECK_H + BODY[1] / 2
/** 처음 · R 의 눈 높이(m) */
const EYE_M = 1.65
const MOVE_MPS = 4
const FAST_MPS = 14
const LIFT_MPS = 3
const MAX_Y = 80
/** 점프 처음 속도(m/s) · 중력(m/s²) — 약 1.2 m 뜀 */
const JUMP_MPS = 7
const GRAVITY = 20
const X_AXIS = new THREE.Vector3(1, 0, 0)
const Y_AXIS = new THREE.Vector3(0, 1, 0)
/**
 * 안개 · 먼 차량 숨김: 걷는 높이에서 안개가 FOG_NEAR 부터 짙어져 FOG_FAR 에서 다 가린다(맵 300 × 153 m — 예전 80 ~ 420 m 로는 다 보였다.
 * 큰 맵에서는 안개 가장자리에서 차가 자주 나타났다 사라져 40 ~ 160 m 로 잡는다.
 * 날아오르면 높이 × FOG_PER_HEIGHT 만큼 더 멀리 보인다. 안개 밖(FOG_FAR + 여유) 차량은 그리지 않고 자리 계산도 FAR_EVERY 번에 한 번만 한다
 * (2D 지도 · 기기 목록용) — 5,000대에서 메인 스레드 갱신 시간의 대부분이 차량마다 하는 자리 계산 · 그리기 준비였다.
 * 다시 구하는 차례(또는 안개 안으로 들어옴)에는 계산 자리에 바로 놓는다(미끄러지듯 따라가지 않는다)
 */
const FOG_NEAR = 40
const FOG_FAR = 160
const FOG_PER_HEIGHT = 3
const CULL_MARGIN_M = 8
const FAR_EVERY = 30
// 그림 부드럽게(SmoothDamp — 직선 3D 거리로 따라감, 15 m 넘으면 순간 이동) · 창 전환 뒤 1.2초 빠르게 따라잡기(CATCHUP)는 2026-11-15 뺐다:
// 곡선 · 분기에서 레일을 가로지르고, 창을 바꿨다 돌아오면 모든 차가 빠르게 미끄러졌다(사용자: 로그 계산 자리 그대로 그린다)
/** 멀리 단계 상자 색(상태 색 없음) */
const FAR_COLOR = '#9aa3ae'
/** 정거장: 바닥 칸(한 변 m) · 받침대(장비 로드포트 높이 · 폭 m) · 색 */
const STATION_TILE = 1.6
const STATION_TABLE_H = 0.9
const STATION_TABLE_W = 0.62
const STATION_EMPTY = '#2f80ed'
/** 꾸밈이 켜져 있을 때 정거장 = 장비 로드포트: 스테이지 [앞뒤, 옆](m) · 통로 쪽 표시 띠 [두께, 높이](m). 윗면 높이는 STATION_TABLE_H 그대로 */
const STATION_PORT: [number, number] = [0.66, 0.56]
const STATION_STRIP: [number, number] = [0.07, 0.14]
/** FOUP 가 받침대에 놓인 정거장 바닥 칸 색 */
const STATION_FULL = '#f08c2e'
/** 클린룸 바닥 타일 한 변(m) */
const FLOOR_TILE_M = 1.2
/** FOUP(300 mm 웨이퍼 통) 크기(m, 길이 · 높이 · 폭) — 실었을 때는 몸체 아래쪽 안 */
const FOUP: [number, number, number] = [0.39, 0.33, 0.34]
/** 이재 그림: 차량이 선 자리에서 이 거리(m) 안 정거장의 받침대를 쓴다(없으면 바닥) */
const STATION_SNAP_M = 3
/** 실은 FOUP 가 몸체 아래로 보이는 높이(m) */
const CARRY_SHOW_M = 0.14
/** 정거장 노드에 이만큼(m) 안에 서 있으면 이재 중으로 본다(그림 미리 시작 · 차량 붙잡기) */
const AT_STATION_M = 0.8

/** 차량 번호 칸이 겹친다고 보는 화면 거리(px, 가로 · 세로) */
const LABEL_W = 72
const LABEL_H = 20
/** 차량 번호를 붙이는 거리(m) · 최대 개수(가까운 차량부터) */
const LABEL_FAR_M = 90
const LABEL_MAX = 160
/** 따라 타기 시점: 기본(뒤) · 측면 · 앞면 · 부감 */
export type RideView = 'back' | 'side' | 'front' | 'top'
const RIDE_VIEW_KEYS: Record<string, RideView | undefined> = {
  Digit1: 'back',
  Digit2: 'side',
  Digit3: 'front',
  Digit4: 'top',
  Numpad1: 'back',
  Numpad2: 'side',
  Numpad3: 'front',
  Numpad4: 'top',
}
const MOVE_KEYS = new Set(['Space', 'ArrowUp', 'ArrowDown', 'ArrowLeft', 'ArrowRight', 'PageUp', 'PageDown'])

// 차량 좌표 m: +X 앞, +Y 위, +Z 오른쪽, 원점 = 몸체 중심, 레일 중심은 +VEHICLE_DROP_M
const RAIL_Y = VEHICLE_DROP_M

/** 차량 좌표에 둔 상자 하나(색 없음 — 같은 재질끼리 합친다) */
function box(size: [number, number, number], at: [number, number, number]): THREE.BufferGeometry {
  const g = new THREE.BoxGeometry(...size)
  g.translate(...at)
  return g.toNonIndexed()
}

function cylinderZ(radius: number, length: number, at: [number, number, number]): THREE.BufferGeometry {
  const g = new THREE.CylinderGeometry(radius, radius, length, 14)
  g.rotateX(Math.PI / 2)
  g.translate(...at)
  return g.toNonIndexed()
}

function roundedBody(segments: number): THREE.BufferGeometry {
  const g = new RoundedBoxGeometry(BODY[0], BODY[1], BODY[2], segments, 0.06)
  return g.toNonIndexed()
}

/** 주행부(레일 아래로 보이는 대차) · 목 · 앞 센서 · 뒤 창 · 아래 열린 바닥 테(어두운 재질) */
function darkParts(): THREE.BufferGeometry {
  const railBottom = RAIL_Y - RAIL_H / 2
  const bodyTop = BODY[1] / 2
  const parts: THREE.BufferGeometry[] = [
    // 레일 안을 달리는 주행부 중 레일 아래로 보이는 대차(앞 · 뒤)와 바퀴 축
    box([0.3, 0.05, 0.2], [0.24, railBottom - 0.025, 0]),
    box([0.3, 0.05, 0.2], [-0.24, railBottom - 0.025, 0]),
    ...[0.24, -0.24].map((x) => cylinderZ(0.035, 0.24, [x, railBottom + 0.02, 0])),
    // 대차와 몸체를 잇는 목
    box([0.5, NECK_H - 0.05, 0.16], [0, (railBottom - 0.05 + bodyTop) / 2, 0]),
    // 앞 장애물 센서(창) · 아래 범퍼 센서 · 뒤 창
    box([0.02, 0.16, 0.42], [BODY[0] / 2 + 0.004, 0.17, 0]),
    box([0.03, 0.05, 0.3], [BODY[0] / 2 + 0.01, -0.22, 0]),
    box([0.02, 0.12, 0.3], [-BODY[0] / 2 - 0.004, 0.17, 0]),
    // 아래 열린 바닥 테(FOUP 가 오르내리는 입구)
    box([BODY[0] - 0.04, 0.03, 0.06], [0, -BODY[1] / 2 - 0.005, BODY[2] / 2 - 0.05]),
    box([BODY[0] - 0.04, 0.03, 0.06], [0, -BODY[1] / 2 - 0.005, -BODY[2] / 2 + 0.05]),
  ]
  return mergeGeometries(parts, false)!
}

/** 상태 색 띠(몸체 둘레, 위쪽) · 지붕 표시등 */
function statusParts(): THREE.BufferGeometry {
  return mergeGeometries([box([BODY[0] + 0.02, 0.04, BODY[2] + 0.02], [0, 0.29, 0]), box([0.1, 0.05, 0.1], [-0.3, BODY[1] / 2 + 0.025, 0.18])], false)!
}

/** 도형 전체를 한 색으로(정점 색) */
function tinted(g: THREE.BufferGeometry, hex: string): THREE.BufferGeometry {
  const c = new THREE.Color(hex)
  const n = g.getAttribute('position').count
  const a = new Float32Array(n * 3)
  for (let i = 0; i < n; i++) {
    a[i * 3] = c.r
    a[i * 3 + 1] = c.g
    a[i * 3 + 2] = c.b
  }
  g.setAttribute('color', new THREE.BufferAttribute(a, 3))
  return g
}

/**
 * 경고등(차량 좌표): 지붕 위 등(받침 + 덮개 — 레일 옆, 레일 아랫면보다 낮게) + 앞 · 뒤 보조등(따라 타기 시점은 차량 뒤 아래라 지붕이 안 보인다).
 * lit = 켜진 모양(밝은 빨강 + 더 밝은 윗면, 꺼진 등을 덮게 조금 크게) · big = 중간 거리용(멀리서도 보이게 크게). 색은 정점 색(빛 계산 없는 재질)
 */
function beaconParts(lit: boolean, big: boolean): THREE.BufferGeometry {
  const top = BODY[1] / 2
  const cyl = (r: number, h: number, y: number, z: number, hex: string) => {
    const g = new THREE.CylinderGeometry(r, r, h, 10)
    g.translate(0.3, y, z)
    return tinted(g.toNonIndexed(), hex)
  }
  const red = lit ? '#ff2b1f' : '#5a2c2c'
  const r = big ? 0.09 : lit ? 0.052 : 0.04
  const h = big ? 0.11 : lit ? 0.08 : 0.07
  const z = big ? -0.22 : -0.2
  const lamp: [number, number, number] = big ? [0.014, 0.12, 0.4] : [0.012, lit ? 0.06 : 0.05, lit ? 0.24 : 0.22]
  const parts = [
    cyl(r, h, top + 0.02 + h / 2, z, red),
    tinted(box(lamp, [-BODY[0] / 2 - 0.009, 0, 0]), red),
    tinted(box(lamp, [BODY[0] / 2 + 0.009, 0, 0]), red),
  ]
  if (lit) parts.push(cyl(r * 0.6, 0.012, top + 0.02 + h + 0.006, z, '#ffd9d2'))
  else parts.push(cyl(0.05, 0.02, top + 0.01, z, '#3a3f47'))
  return mergeGeometries(parts, false)!
}

/** 클린룸 바닥 무늬(타일 한 장 = 캔버스 한 장, 이음선 · 작은 구멍). rx · rz = 바닥 전체에 반복할 장 수 */
function floorTexture(rx: number, rz: number): THREE.Texture {
  const c = document.createElement('canvas')
  c.width = c.height = 128
  const g = c.getContext('2d')!
  g.fillStyle = '#e2e6eb'
  g.fillRect(0, 0, 128, 128)
  g.fillStyle = '#d3d9e0'
  for (let y = 16; y < 128; y += 16) for (let x = 16; x < 128; x += 16) g.fillRect(x - 1, y - 1, 2, 2)
  g.strokeStyle = '#b7bfc9'
  g.lineWidth = 3
  g.strokeRect(1.5, 1.5, 125, 125)
  const t = new THREE.CanvasTexture(c)
  t.wrapS = t.wrapT = THREE.RepeatWrapping
  t.repeat.set(rx, rz)
  t.anisotropy = 8
  t.colorSpace = THREE.SRGBColorSpace
  return t
}

/** 자유 시점(걷기 · 날기) · 차량 따라 타기. 위에서 보기는 2D 지도 모달(O)로 대신한다 */
export type ViewMode = 'free' | 'ride'

export interface TourStats {
  vehicles: number
  near: number
  mid: number
  far: number
  /** 안개 밖이라 그리지 않은 차량 */
  hidden: number
  drawCalls: number
}

export class TourEngine {
  readonly renderer: THREE.WebGLRenderer
  readonly scene = new THREE.Scene()
  readonly camera: THREE.PerspectiveCamera
  private readonly idx: Map3dIndex
  private readonly lod: LodConfig
  private readonly canvas: HTMLCanvasElement
  private raf = 0
  private last = 0
  /** 지금 그리기 간격(ms) — 0 이면 가변(매 화면 프레임). 기본 TOUR_MAX_FPS, setFrameCap 으로 바꾼다 */
  private frameMs = capMs(TOUR_MAX_FPS)
  /** 초당 그리기 횟수를 바꾼다(예: 기기 목록이 열려 있는 동안 TOUR_LIST_FPS). 양수면 그 횟수로 고정, -1(0 이하)이면 TOUR_MAX_FPS 그대로 */
  setFrameCap(fps: number) {
    this.frameMs = fps > 0 ? capMs(fps) : capMs(TOUR_MAX_FPS)
  }
  private disposed = false
  private readonly keys: Record<string, boolean> = {}
  private readonly eye = new THREE.Vector3()
  private yaw = 0
  private pitch = -0.1
  private mode: ViewMode = 'free'
  private rideId: string | null = null
  /** 따라 타기 카메라 방향(차량 방향을 따라간다 — 카메라만. 차량 그림은 계산 자리 · 방향 그대로) · 그 값이 어느 차량 것인지 */
  private readonly rideYaw: YawFollow = { yaw: 0, vel: 0 }
  private rideYawFor: string | null = null
  /** 따라 타기 시점(숫자키 1 · 2 · 3 · 4): 기본(뒤) · 측면 · 앞면 · 부감 — 기기를 바꿔도 그대로 */
  private rideView: RideView = 'back'
  private dragging = false
  private downAt: [number, number] | null = null
  private vy = 0
  private flying = false
  private lastSpace = 0
  private inputEnabled = true
  private unbind: () => void = () => {}
  // 차량
  private readonly nearBody: THREE.InstancedMesh
  private readonly nearDark: THREE.InstancedMesh
  private readonly nearStatus: THREE.InstancedMesh
  private readonly midBody: THREE.InstancedMesh
  private readonly midStatus: THREE.InstancedMesh
  // 경고등(beacon.ts): 꺼진 등(가까이 차량 전부) · 켜진 등(이상 차량만 — 가까이 · 중간). 켜진 등은 깜빡이는 박자에 맞춰 보였다 숨긴다
  private readonly beaconOff: THREE.InstancedMesh
  private readonly beaconNear: THREE.InstancedMesh
  private readonly beaconMid: THREE.InstancedMesh
  /** 차량별(이번 갱신 순서): 이상(abnormal)인지 · 켜진 등 인스턴스 번호(없으면 -1) */
  private abn = new Uint8Array(0)
  private litAt = new Int32Array(0)
  private readonly far: THREE.InstancedMesh
  // 이재
  private readonly foups: THREE.InstancedMesh
  private readonly grips: THREE.InstancedMesh
  private readonly belts: THREE.InstancedMesh
  private source: TransferSource | null = null
  /** 정거장 노드 → 받침대 윗면 중심(장면 m) */
  private readonly stationTop = new Map<number, THREE.Vector3>()
  /** 정거장 노드 → 차가 서는 포트 자리(링크 · mm). 그 노드에 도착해 선 차는 이 자리에 그린다(생성기가 포트 자리에 선다) */
  private readonly stationSpot = new Map<number, { link: number; offset: number }>()
  /** 정거장 격자(5 m 칸) — 차량 자리에서 가까운 정거장 찾기 */
  private readonly stationGrid = new Map<string, number[]>()
  /** FOUP 가 받침대에 놓인 정거장 노드 */
  private readonly placed = new Set<number>()
  /** 정거장 바닥 칸(색 = FOUP 있음 · 없음) · 노드 → 칸 번호 · 바뀌어서 다시 칠해야 하는지 */
  private stationTiles: THREE.InstancedMesh | null = null
  private stationTables: THREE.InstancedMesh | null = null
  /** 정거장별 [x, z, 통로 쪽 방향 x, 방향 z](장비 반대쪽 — 장비를 모르면 0, 0) */
  private readonly stationAt: number[] = []
  private readonly tileOf = new Map<number, number>()
  private tilesDirty = true
  private ids: string[] = []
  /** 차량별 관제 색(미니맵이 읽는다) */
  private colors: string[] = []
  private poses: Pose3[] = []
  private tiers = new Uint8Array(0)
  private readonly prevTier = new Map<string, number>()
  private d2 = new Float64Array(0)
  private stats: TourStats = { vehicles: 0, near: 0, mid: 0, far: 0, hidden: 0, drawCalls: 0 }
  /** 그릴 자세(계산 자리 그대로 + 앞차 간격 · 정거장 포트 자리) · 차량별 지난번 그린 자세 */
  private readonly placer: VehiclePlacer
  /** 차량별 그리기 상태(이번 갱신 순서) · 인스턴스 번호(가까이 · 중간 메시 안) · 매 프레임 옮길 차량(가까이 · 중간)과 그 수 */
  private slots: DrawSlot[] = []
  private instAt = new Int32Array(0)
  private animIdx = new Int32Array(0)
  private animCount = 0
  /** 안개 밖이라 그리지 않는 차량(이번 갱신 순서 기준) */
  private hidden = new Uint8Array(0)
  private updateNo = 0
  private colorObjs: THREE.Color[] = []
  private readonly tmpM = new THREE.Matrix4()
  private readonly tmpQ = new THREE.Quaternion()
  private readonly tmpV = new THREE.Vector3()
  private readonly tmpS = new THREE.Vector3(1, 1, 1)
  private readonly colorCache = new Map<string, THREE.Color>()
  private readonly raycaster = new THREE.Raycaster()
  // 주변(바닥 · 장비 · 클린룸 꾸밈): 꾸밈을 끄면 예전 장비 상자 · 바닥 무늬로 그린다. 둘 다 처음 쓸 때 만든다
  private readonly hemi = new THREE.HemisphereLight('#ffffff', '#c9d0d8', 1.25)
  private readonly sun = new THREE.DirectionalLight('#ffffff', 1.3)
  private floorMat: THREE.MeshLambertMaterial | null = null
  private floorSize: [number, number] = [1, 1]
  private floorPlain: THREE.Texture | null = null
  private floorFab: THREE.Texture | null = null
  private plainEquipment: THREE.InstancedMesh | null = null
  private decor: FabDecor | null = null
  private decorOn = false
  /** 약한 자동 품질(quality.ts): 그린 간격으로 단계를 정한다 · 앞서 그린 시각 · 지금 적용한 단계 */
  private readonly quality = new QualityStepper()
  private drawnAt = 0
  private qualityLevel = 0
  onPickVehicle: ((id: string) => void) | null = null
  onModeChange: ((mode: ViewMode) => void) | null = null
  /** O 키 — 2D 지도 모달을 열어 달라 */
  onRequestMap: (() => void) | null = null
  onFlyChange: ((flying: boolean) => void) | null = null

  constructor(canvas: HTMLCanvasElement, idx: Map3dIndex, capacity = 5000, lod: LodConfig = DEFAULT_LOD) {
    this.canvas = canvas
    this.idx = idx
    this.lod = lod
    this.placer = new VehiclePlacer(idx, this.stationSpot)
    this.renderer = new THREE.WebGLRenderer({ canvas, antialias: true, powerPreference: 'high-performance' })
    this.renderer.setPixelRatio(Math.min(window.devicePixelRatio, TOUR_QUALITY_PIXEL_RATIO[0]))
    this.scene.background = new THREE.Color('#e9edf2')
    this.scene.fog = new THREE.Fog('#e9edf2', FOG_NEAR, FOG_FAR)
    this.camera = new THREE.PerspectiveCamera(60, 1, 0.1, 1500)
    this.scene.add(this.hemi)
    this.scene.add(this.sun)
    this.buildRails()
    const inst = (geo: THREE.BufferGeometry, mat: THREE.Material, n: number, colored: boolean) => {
      const m = new THREE.InstancedMesh(geo, mat, Math.max(1, n))
      m.count = 0
      m.frustumCulled = false
      if (colored) m.instanceColor = new THREE.InstancedBufferAttribute(new Float32Array(Math.max(1, n) * 3), 3)
      this.scene.add(m)
      return m
    }
    const white = new THREE.MeshStandardMaterial({ color: '#f4f6f8', roughness: 0.45, metalness: 0.05, emissive: '#3b4048', emissiveIntensity: 0.35 })
    const dark = new THREE.MeshStandardMaterial({ color: '#2b3340', roughness: 0.5, metalness: 0.35 })
    // 상태 띠는 빛을 덜 받게(MeshBasic) — 어두운 쪽에서도 색이 보이게
    const status = new THREE.MeshBasicMaterial({ color: '#ffffff' })
    const near = Math.max(1, lod.nearMax)
    this.nearBody = inst(roundedBody(3), white, near, false)
    this.nearDark = inst(darkParts(), dark, near, false)
    this.nearStatus = inst(statusParts(), status, near, true)
    this.midBody = inst(roundedBody(1), white, lod.midMax, false)
    this.midStatus = inst(box([BODY[0] + 0.02, 0.08, BODY[2] + 0.02], [0, 0.29, 0]), status, lod.midMax, true)
    this.far = inst(new THREE.BoxGeometry(BODY[0], BODY[1], BODY[2]), new THREE.MeshLambertMaterial({ color: FAR_COLOR }), capacity, false)
    const lamp = new THREE.MeshBasicMaterial({ vertexColors: true })
    this.beaconOff = inst(beaconParts(false, false), lamp, near, false)
    this.beaconNear = inst(beaconParts(true, false), lamp, near, false)
    this.beaconMid = inst(beaconParts(true, true), lamp, lod.midMax, false)
    // 이재: FOUP · 그리퍼 판 · 줄 2가닥(길이 1 m, 위끝이 원점 — 길이만큼 늘인다)
    const beltGeoms = ([-0.12, 0.12] as const).map((z) => {
      const g = new THREE.CylinderGeometry(0.008, 0.008, 1, 6)
      g.translate(0, -0.5, z)
      return g.toNonIndexed()
    })
    const stations = idx.map.stations.length
    this.foups = inst(new THREE.BoxGeometry(...FOUP), new THREE.MeshStandardMaterial({ color: '#e3e7ec', roughness: 0.35 }), near + lod.midMax + stations, false)
    this.grips = inst(new THREE.BoxGeometry(FOUP[0] + 0.04, 0.04, FOUP[2] + 0.04), new THREE.MeshStandardMaterial({ color: '#59636f', roughness: 0.6 }), near + lod.midMax, false)
    this.belts = inst(mergeGeometries(beltGeoms, false)!, new THREE.MeshLambertMaterial({ color: '#2b3442' }), near + lod.midMax, false)
    this.buildStations()
    this.resetView()
    this.bindInput()
    // 창 · 탭을 바꿨다 돌아와도 따로 하는 일이 없다: 다음 setVehicles 가 그때 계산 자리에 바로 그린다
    this.resize()
    this.raf = requestAnimationFrame(this.loop)
  }

  /** 레일(한 번만)과 위치를 잡기 위한 옅은 바닥 */
  private buildRails() {
    const { idx } = this
    let segs = 0
    for (const p of idx.paths.values()) segs += p.cum.length - 1
    const rails = new THREE.InstancedMesh(
      new THREE.BoxGeometry(1, RAIL_H, RAIL_W),
      new THREE.MeshStandardMaterial({ color: '#8f9bab', roughness: 0.5, metalness: 0.4 }),
      Math.max(1, segs),
    )
    let k = 0
    const a = new THREE.Vector3()
    const b = new THREE.Vector3()
    const dir = new THREE.Vector3()
    const q = new THREE.Quaternion()
    for (const p of idx.paths.values()) {
      for (let i = 1; i < p.cum.length; i++) {
        a.set(p.pts[(i - 1) * 3], p.pts[(i - 1) * 3 + 1], p.pts[(i - 1) * 3 + 2])
        b.set(p.pts[i * 3], p.pts[i * 3 + 1], p.pts[i * 3 + 2])
        dir.subVectors(b, a)
        const len = dir.length()
        if (len <= 0) continue
        q.setFromUnitVectors(X_AXIS, dir.normalize())
        this.tmpM.compose(a.add(b).multiplyScalar(0.5), q, this.tmpS.set(len + 0.02, 1, 1))
        rails.setMatrixAt(k++, this.tmpM)
      }
    }
    rails.count = k
    this.scene.add(rails)
    const ex = idx.extent
    const fw = ex.maxX - ex.minX + 60
    const fd = ex.maxZ - ex.minZ + 60
    this.floorSize = [fw, fd]
    this.floorMat = new THREE.MeshLambertMaterial()
    const floor = new THREE.Mesh(new THREE.PlaneGeometry(fw, fd), this.floorMat)
    floor.rotation.x = -Math.PI / 2
    floor.position.set((ex.minX + ex.maxX) / 2, 0, (ex.minZ + ex.maxZ) / 2)
    this.scene.add(floor)
    this.setFabDecor(TOUR_FAB_DECOR)
  }

  /**
   * 클린룸 꾸밈 켜고 끄기(처음 값 TOUR_FAB_DECOR). 켜면 fabDecor.ts 가 장비 · 천장 · 벽 · 기둥 · 걸이를 그리고 조명을 조금 차게,
   * 끄면 예전 바닥 무늬 + 장비 상자. 레일 · 차량 · 정거장 · 이재는 그대로
   */
  setFabDecor(on: boolean) {
    this.decorOn = on
    const [fw, fd] = this.floorSize
    const ex = this.idx.extent
    if (on) {
      if (!this.decor) {
        this.decor = new FabDecor(this.idx, {
          floorTileM: FLOOR_TILE_M,
          floorOrigin: { x: (ex.minX + ex.maxX) / 2 - fw / 2, z: (ex.minZ + ex.maxZ) / 2 + fd / 2 },
          railW: RAIL_W,
          railH: RAIL_H,
        })
        this.decor.detailM = TOUR_QUALITY_DETAIL_M[this.qualityLevel]
        this.scene.add(this.decor.group)
      }
      this.floorFab ??= fabFloorTexture(fw / FLOOR_TILE_M, fd / FLOOR_TILE_M)
    } else {
      this.plainEquipment ??= this.buildEquipment()
      this.floorPlain ??= floorTexture(fw / FLOOR_TILE_M, fd / FLOOR_TILE_M)
    }
    if (this.decor) this.decor.group.visible = on
    if (this.plainEquipment) this.plainEquipment.visible = !on
    this.layoutStations()
    if (this.floorMat) {
      this.floorMat.map = on ? this.floorFab : this.floorPlain
      this.floorMat.needsUpdate = true
    }
    // 조명: 천장에서 내려오는 찬 흰빛 + 부드러운 방향광(그림자 없음)
    this.hemi.color.set(on ? '#f3f8ff' : '#ffffff')
    this.hemi.groundColor.set(on ? '#cbd3dd' : '#c9d0d8')
    this.sun.intensity = on ? 1.15 : 1.3
    this.sun.position.set(on ? 40 : 80, 160, on ? 50 : 60)
  }

  /** 장비: map3d equipment 자리(중심으로 봄) · 너비 · 깊이 · 높이 상자. 색은 장비 그룹 해시로 조금씩 다르게 */
  private buildEquipment(): THREE.InstancedMesh | null {
    const list = this.idx.map.equipment
    if (list.length === 0) return null
    const eq = new THREE.InstancedMesh(
      new THREE.BoxGeometry(1, 1, 1),
      new THREE.MeshLambertMaterial({ emissive: '#5a636e', emissiveIntensity: 0.35 }),
      list.length,
    )
    eq.instanceColor = new THREE.InstancedBufferAttribute(new Float32Array(list.length * 3), 3)
    const q = new THREE.Quaternion()
    const shades = ['#e4e8ed', '#dbe1e7', '#eef1f4', '#d4dbe3', '#e8ecf0']
    let k = 0
    for (const e of list) {
      const w = e.width / 1000
      const d = e.depth / 1000
      const h = e.height / 1000
      if (!(w > 0 && d > 0 && h > 0)) continue
      const [x, , z] = sceneOf(this.idx, e.x, e.y, 0)
      this.tmpM.compose(this.tmpV.set(x, h / 2, z), q, this.tmpS.set(w, h, d))
      eq.setMatrixAt(k, this.tmpM)
      let hash = 0
      const g = e.toolGroup ?? ''
      for (let i = 0; i < g.length; i++) hash = (hash * 31 + g.charCodeAt(i)) | 0
      eq.setColorAt(k++, this.colorOf(shades[Math.abs(hash) % shades.length]))
    }
    eq.count = k
    this.scene.add(eq)
    return eq
  }

  /** 시연 정거장: 차가 서는 노드 바로 아래 바닥 칸(색) + 받침대(윗면에 FOUP). 처음에는 반쯤(정거장 이름 해시) FOUP 가 놓여 있다 */
  private buildStations() {
    const list = this.idx.map.stations
    if (list.length === 0) return
    const tiles = new THREE.InstancedMesh(new THREE.BoxGeometry(STATION_TILE, 0.02, STATION_TILE), new THREE.MeshLambertMaterial(), list.length)
    tiles.instanceColor = new THREE.InstancedBufferAttribute(new Float32Array(list.length * 3), 3)
    this.stationTiles = tiles
    const tables = new THREE.InstancedMesh(
      new THREE.BoxGeometry(STATION_TABLE_W, STATION_TABLE_H, STATION_TABLE_W),
      new THREE.MeshStandardMaterial({ color: '#7a8594', roughness: 0.6, metalness: 0.2 }),
      list.length,
    )
    this.stationTables = tables
    const eqById = new Map(this.idx.map.equipment.map((e) => [e.id, e]))
    list.forEach((st, i) => {
      // 포트 자리(링크 · 거리)가 있으면 거기, 없으면 노드 자리
      const spot = st.link != null && st.offset != null ? poseOf(this.idx, { link: st.link, offset: st.offset }) : null
      if (st.link != null && st.offset != null) this.stationSpot.set(st.node, { link: st.link, offset: st.offset })
      const [x, z] = spot ? [spot.x, spot.z] : (([px, , pz]) => [px, pz])(sceneOf(this.idx, st.x, st.y, 0))
      // 통로 쪽(포트의 장비 반대쪽) — 꾸밈이 켜져 있을 때 표시 띠를 붙이는 면
      const eq = eqById.get((st.port ? this.idx.portsById.get(st.port)?.equipment : undefined) ?? '')
      let ux = 0
      let uz = 0
      if (eq) {
        const [ex, , ez] = sceneOf(this.idx, eq.x, eq.y, 0)
        if (Math.abs(x - ex) >= Math.abs(z - ez)) ux = x >= ex ? 1 : -1
        else uz = z >= ez ? 1 : -1
      }
      this.stationAt.push(x, z, ux, uz)
      this.tileOf.set(st.node, i)
      this.stationTop.set(st.node, new THREE.Vector3(x, STATION_TABLE_H, z))
      const key = `${Math.floor(x / 5)},${Math.floor(z / 5)}`
      const cell = this.stationGrid.get(key)
      if (cell) cell.push(st.node)
      else this.stationGrid.set(key, [st.node])
      let h = 0
      for (let k = 0; k < st.name.length; k++) h = (h * 31 + st.name.charCodeAt(k)) | 0
      if ((h & 1) === 0) this.placed.add(st.node)
    })
    tiles.count = list.length
    tables.count = list.length
    this.scene.add(tiles)
    this.scene.add(tables)
    this.layoutStations()
  }

  /**
   * 정거장 그림을 놓는다(자리 · 받침 윗면 높이는 그대로 — FOUP 는 늘 stationTop 에 놓인다).
   *   꾸밈 끔: 바닥 칸(색) + 받침대(예전 그대로).
   *   꾸밈 켬: 장비 로드포트 — 받침대를 로드포트 스테이지 크기로(뒤의 EFEM · 문은 fabDecor 가 그 장비에 그린다), 바닥 칸은 스테이지 통로 쪽
   *   위 모서리의 표시 띠로 줄인다. 띠 색은 그대로 FOUP 있음(주황) · 없음(파랑) — 같은 인스턴스라 색 갱신(tilesDirty)도 그대로다
   */
  private layoutStations() {
    const tiles = this.stationTiles
    const tables = this.stationTables
    if (!tiles || !tables) return
    const q = new THREE.Quaternion()
    const at = this.stationAt
    for (let i = 0; i * 4 < at.length; i++) {
      const x = at[i * 4]
      const z = at[i * 4 + 1]
      const ux = at[i * 4 + 2]
      const uz = at[i * 4 + 3]
      if (!this.decorOn) {
        this.tmpM.compose(this.tmpV.set(x, 0.011, z), q, this.tmpS.set(1, 1, 1))
        tiles.setMatrixAt(i, this.tmpM)
        this.tmpM.compose(this.tmpV.set(x, STATION_TABLE_H / 2, z), q, this.tmpS.set(1, 1, 1))
        tables.setMatrixAt(i, this.tmpM)
        continue
      }
      // 앞뒤(장비 ↔ 통로) 방향이 X 인지. 장비를 모르면 X 로 본다
      const alongX = uz === 0
      const dx = ux === 0 && uz === 0 ? 1 : ux
      const deep = STATION_PORT[0]
      const wide = STATION_PORT[1]
      this.tmpM.compose(this.tmpV.set(x, STATION_TABLE_H / 2, z), q, this.tmpS.set((alongX ? deep : wide) / STATION_TABLE_W, 1, (alongX ? wide : deep) / STATION_TABLE_W))
      tables.setMatrixAt(i, this.tmpM)
      const off = deep / 2 + STATION_STRIP[0] / 2
      this.tmpM.compose(
        this.tmpV.set(x + dx * off, STATION_TABLE_H - STATION_STRIP[1] / 2, z + uz * off),
        q,
        this.tmpS.set((alongX ? STATION_STRIP[0] : wide) / STATION_TILE, STATION_STRIP[1] / 0.02, (alongX ? wide : STATION_STRIP[0]) / STATION_TILE),
      )
      tiles.setMatrixAt(i, this.tmpM)
    }
    tiles.instanceMatrix.needsUpdate = true
    tables.instanceMatrix.needsUpdate = true
    // 자리가 바뀌었으니 경계 구를 다시 구한다(화면 밖 · 안개 밖 거르기)
    tiles.computeBoundingSphere()
    tables.computeBoundingSphere()
  }

  /** 장면 (x, z) 에서 STATION_SNAP_M 안 가장 가까운 정거장 노드 */
  private stationNear(x: number, z: number): number | null {
    let best: number | null = null
    let bd = STATION_SNAP_M * STATION_SNAP_M
    const cx = Math.floor(x / 5)
    const cz = Math.floor(z / 5)
    for (let i = -1; i <= 1; i++)
      for (let j = -1; j <= 1; j++) {
        for (const node of this.stationGrid.get(`${cx + i},${cz + j}`) ?? []) {
          const t = this.stationTop.get(node)!
          const d = (t.x - x) ** 2 + (t.z - z) ** 2
          if (d < bd) {
            bd = d
            best = node
          }
        }
      }
    return best
  }

  /** 이재 진행 출처(transfer.ts). 없으면 이재를 그리지 않는다 */
  setTransferSource(src: TransferSource | null) {
    this.source = src
  }

  private resetView() {
    const ex = this.idx.extent
    this.eye.set((ex.minX + ex.maxX) / 2, EYE_M, (ex.minZ + ex.maxZ) / 2)
    this.vy = 0
    this.flying = false
    this.yaw = 0
    this.pitch = -0.1
  }

  /**
   * 차량 자리 갱신(가벼우면 매 프레임, 무거우면 위치 워커 프레임마다 — 초당 30번). frameAt = 그 계산 자리를 만든 워커 프레임 시각
   * (같은 프레임이면 같은 값 — 없으면 지금 계산한 자리로 본다). 새 프레임이면 vehiclePlacer 가 계산 자리를 받아(앞차 간격 · 정거장 포트 자리
   * 보정, 뒤로 밀지 않음) 지금 그린 자리에서 거기까지 레일 위로 가는 구간을 정하고, 그리기 프레임마다(animateVehicles) 그 구간 위에 그린다
   */
  setVehicles(positions: readonly VehiclePosition[], frameAt?: number) {
    const now = performance.now()
    if (this.placer.beginFrame(now, frameAt)) this.placer.prepare(positions)
    const n = positions.length
    if (this.poses.length < n) for (let i = this.poses.length; i < n; i++) this.poses.push({ x: 0, y: 0, z: 0, dx: 1, dy: 0, dz: 0 })
    if (this.d2.length < n) this.d2 = new Float64Array(Math.max(n, this.d2.length * 2))
    if (this.tiers.length < n) this.tiers = new Uint8Array(Math.max(n, this.tiers.length * 2))
    if (this.hidden.length < n) this.hidden = new Uint8Array(Math.max(n, this.hidden.length * 2))
    if (this.instAt.length < n) this.instAt = new Int32Array(Math.max(n, this.instAt.length * 2))
    if (this.animIdx.length < n) this.animIdx = new Int32Array(Math.max(n, this.animIdx.length * 2))
    if (this.abn.length < n) this.abn = new Uint8Array(Math.max(n, this.abn.length * 2))
    if (this.litAt.length < n) this.litAt = new Int32Array(Math.max(n, this.litAt.length * 2))
    if (this.slots.length < n) this.slots.length = n
    const ids: string[] = []
    const placed: VehiclePosition[] = []
    const prevArr = new Uint8Array(n)
    const cam = this.camera.position
    const cull = this.viewFar() + CULL_MARGIN_M
    const cull2 = cull * cull
    this.updateNo++
    let m = 0
    let hiddenCount = 0
    for (const p of positions) {
      // 안개 밖(지난번 그린 자리 기준)이고 고른 차량이 아니면: FAR_EVERY 번에 한 번만 자리를 다시 구하고 그리지 않는다.
      // 다시 구하는 차례에는 계산 자리에 바로 놓는다(프레임을 건너뛴 차는 vehiclePlacer 가 잇지 않는다)
      const prev = this.placer.slot(p.vehicleId)
      if (prev && p.vehicleId !== this.rideId) {
        const ddx = prev.x - cam.x
        const ddy = prev.y - VEHICLE_DROP_M - cam.y
        const ddz = prev.z - cam.z
        const pd2 = ddx * ddx + ddy * ddy + ddz * ddz
        if (pd2 > cull2 && (this.updateNo + m) % FAR_EVERY !== 0) {
          const pose = this.poses[m]
          pose.x = prev.x
          pose.y = prev.y
          pose.z = prev.z
          pose.dx = prev.dx
          pose.dy = prev.dy
          pose.dz = prev.dz
          this.slots[m] = prev
          ids.push(p.vehicleId)
          placed.push(p)
          this.d2[m] = pd2
          this.hidden[m] = 1
          this.abn[m] = beaconLit(p.control) ? 1 : 0
          prevArr[m] = 2
          hiddenCount++
          m++
          continue
        }
      }
      const slot = this.placer.place(p, now)
      if (!slot) continue
      const pose = this.placer.poseAt(slot, now, this.poses[m])
      this.slots[m] = slot
      // 정거장 노드에 도착해 선 차: 장비 상태 API(5초)를 기다리지 않고 이재 그림을 미리 시작(실었으면 놓기, 비었으면 집기).
      // 정거장을 벗어나면 미리 시작한 것은 바로 지운다
      if (this.source?.guessStart) {
        const node = this.stationNear(pose.x, pose.z)
        const t = node !== null ? this.stationTop.get(node)! : null
        const atStation = !!t && Math.hypot(t.x - pose.x, t.z - pose.z) <= AT_STATION_M
        if (atStation && p.state === 'stopped' && 'node' in p.place && (p.place.node === node || this.stationSpot.has(p.place.node))) {
          this.source.guessStart(p.vehicleId, this.source.carrying(p.vehicleId) ? 'LOADING' : 'UNLOADING', now)
        } else if (!atStation) {
          this.source.cancelGuess?.(p.vehicleId, now)
        }
      }
      ids.push(p.vehicleId)
      placed.push(p)
      const dx = pose.x - cam.x
      const dy = pose.y - VEHICLE_DROP_M - cam.y
      const dz = pose.z - cam.z
      this.d2[m] = dx * dx + dy * dy + dz * dz
      this.hidden[m] = this.d2[m] > cull2 && p.vehicleId !== this.rideId ? 1 : 0
      if (this.hidden[m]) hiddenCount++
      this.abn[m] = beaconLit(p.control) ? 1 : 0
      prevArr[m] = this.prevTier.get(p.vehicleId) ?? 2
      m++
    }
    const tiers = this.tiers
    const r = assignLod(this.d2, m, this.lod, prevArr, tiers)
    this.prevTier.clear()
    const colors: string[] = new Array(m)
    if (this.colorObjs.length < m) this.colorObjs.length = m
    for (let i = 0; i < m; i++) {
      this.prevTier.set(ids[i], tiers[i])
      colors[i] = vehicleColor(placed[i])
      this.colorObjs[i] = this.colorOf(colors[i])
    }
    this.ids = ids
    this.colors = colors
    const { mi, fi } = this.fillInstances()
    this.stats = { vehicles: m, near: r.near, mid: mi, far: fi, hidden: hiddenCount, drawCalls: this.renderer.info.render.calls }
  }

  /** 차량 한 대의 인스턴스 행렬(tmpM) — 앞(+X)을 진행 방향으로 돌리기만 한다 */
  private composeVehicle(pose: Pose3) {
    // 수평 유지 — 실제 OHT 는 레일에 매달려 늘 아래로 서 있고, 경사 방향대로 기울이면 경사 · 곡선이 만나는 곳에서 몸체가 비틀려 보였다
    this.tmpQ.setFromAxisAngle(Y_AXIS, Math.atan2(-pose.dz, pose.dx))
    this.tmpM.compose(this.tmpV.set(pose.x, pose.y - VEHICLE_DROP_M, pose.z), this.tmpQ, this.tmpS.set(1, 1, 1))
  }

  /**
   * 그리기 프레임마다: 가까이 · 중간 단계 차량을 이번 구간 위 지금 자리로 옮긴다(구간 끝까지 간 차는 건너뜀). 멀리 단계는 setVehicles 때만
   * (150 m 넘게 떨어진 회색 상자 — 30번/초로 충분하고, 5,000대를 매 프레임 다시 놓지 않는다). 새 객체를 만들지 않는다
   */
  private animateVehicles(now: number) {
    let moved0 = false
    let moved1 = false
    let lit0 = false
    let lit1 = false
    for (let k = 0; k < this.animCount; k++) {
      const i = this.animIdx[k]
      const slot = this.slots[i]
      if (!slot || slot.settled) continue
      const pose = this.placer.poseAt(slot, now, this.poses[i])
      this.composeVehicle(pose)
      const at = this.instAt[i]
      if (this.tiers[i] === 0) {
        this.nearBody.setMatrixAt(at, this.tmpM)
        this.nearDark.setMatrixAt(at, this.tmpM)
        this.nearStatus.setMatrixAt(at, this.tmpM)
        this.beaconOff.setMatrixAt(at, this.tmpM)
        if (this.litAt[i] >= 0) {
          this.beaconNear.setMatrixAt(this.litAt[i], this.tmpM)
          lit0 = true
        }
        moved0 = true
      } else {
        this.midBody.setMatrixAt(at, this.tmpM)
        this.midStatus.setMatrixAt(at, this.tmpM)
        if (this.litAt[i] >= 0) {
          this.beaconMid.setMatrixAt(this.litAt[i], this.tmpM)
          lit1 = true
        }
        moved1 = true
      }
    }
    if (lit0) this.beaconNear.instanceMatrix.needsUpdate = true
    if (lit1) this.beaconMid.instanceMatrix.needsUpdate = true
    if (moved0) {
      this.nearBody.instanceMatrix.needsUpdate = true
      this.nearDark.instanceMatrix.needsUpdate = true
      this.nearStatus.instanceMatrix.needsUpdate = true
      this.beaconOff.instanceMatrix.needsUpdate = true
    }
    if (moved1) {
      this.midBody.instanceMatrix.needsUpdate = true
      this.midStatus.instanceMatrix.needsUpdate = true
    }
  }

  /** 그린 자리(poses) · 단계(tiers) · 숨김으로 인스턴스 행렬을 채운다. 매 프레임 옮길 차량(가까이 · 중간)과 그 인스턴스 번호를 기억한다 */
  private fillInstances(): { ni: number; mi: number; fi: number } {
    const m = this.ids.length
    const tiers = this.tiers
    let ni = 0
    let mi = 0
    let fi = 0
    let ai = 0
    let nl = 0
    let ml = 0
    this.nearIdx.length = 0
    for (let i = 0; i < m; i++) {
      if (this.hidden[i]) continue
      const pose = this.poses[i]
      const tier = tiers[i]
      this.composeVehicle(pose)
      const color = this.colorObjs[i]
      // 번호를 붙일 차량: 가까이 단계 + 중간 단계 중 LABEL_FAR_M 안(멀리서도 보이게 — 사용자 요청)
      if (tier === 0 || (tier === 1 && this.d2[i] <= LABEL_FAR_M * LABEL_FAR_M)) this.nearIdx.push(i)
      if (tier === 0) {
        this.animIdx[ai++] = i
        this.instAt[i] = ni
        this.nearBody.setMatrixAt(ni, this.tmpM)
        this.nearDark.setMatrixAt(ni, this.tmpM)
        this.nearStatus.setMatrixAt(ni, this.tmpM)
        this.beaconOff.setMatrixAt(ni, this.tmpM)
        this.litAt[i] = this.abn[i] ? nl : -1
        if (this.abn[i]) this.beaconNear.setMatrixAt(nl++, this.tmpM)
        this.nearStatus.setColorAt(ni++, color)
      } else if (tier === 1) {
        this.animIdx[ai++] = i
        this.instAt[i] = mi
        this.midBody.setMatrixAt(mi, this.tmpM)
        this.midStatus.setMatrixAt(mi, this.tmpM)
        this.litAt[i] = this.abn[i] ? ml : -1
        if (this.abn[i]) this.beaconMid.setMatrixAt(ml++, this.tmpM)
        this.midStatus.setColorAt(mi++, color)
      } else {
        this.far.setMatrixAt(fi++, this.tmpM)
      }
    }
    this.animCount = ai
    for (const mesh of [this.nearBody, this.nearDark, this.nearStatus, this.beaconOff]) this.commit(mesh, ni)
    this.commit(this.beaconNear, nl)
    this.commit(this.beaconMid, ml)
    for (const mesh of [this.midBody, this.midStatus]) this.commit(mesh, mi)
    this.commit(this.far, fi)
    this.fillTransfers()
    return { ni, mi, fi }
  }

  /**
   * 이재 그림(가까이 · 중간 단계 차량만): 차량 바로 아래 정거장 받침대(없으면 바닥)까지 줄이 내려가고 그리퍼가 FOUP 를 집거나 놓는다.
   * 싣고 있으면 몸체 아래쪽 안에 FOUP. 받침대에 놓인 FOUP 는 정거장마다 그린다(집으면 없어지고 놓으면 생긴다)
   */
  private fillTransfers() {
    const src = this.source
    let fo = 0
    let gr = 0
    const now = performance.now()
    if (src) {
      for (let i = 0; i < this.ids.length; i++) {
        if (this.hidden[i] || this.tiers[i] > 1) continue
        const id = this.ids[i]
        const pose = this.poses[i]
        const bodyCenter = pose.y - VEHICLE_DROP_M
        // 실은 FOUP: 몸체 아래로 CARRY_SHOW_M 만큼 보이게(가까이서 실음 · 빔이 구분되게)
        const restY = bodyCenter - BODY[1] / 2 + FOUP[1] / 2 - CARRY_SHOW_M
        this.tmpQ.setFromAxisAngle(Y_AXIS, Math.atan2(-pose.dz, pose.dx))
        const snap = src.at(id, now)
        if (!snap) {
          if (src.carrying(id)) {
            this.tmpM.compose(this.tmpV.set(pose.x, restY, pose.z), this.tmpQ, this.tmpS.set(1, 1, 1))
            this.foups.setMatrixAt(fo++, this.tmpM)
          }
          continue
        }
        const node = this.stationNear(pose.x, pose.z)
        if (node === null) {
          // 정거장을 떠났다(그림이 늦게 끝남) — 줄 · 그리퍼는 그리지 않고, 실은 FOUP 만 몸체에
          if (snap.foup === 'vehicle') {
            this.tmpM.compose(this.tmpV.set(pose.x, restY, pose.z), this.tmpQ, this.tmpS.set(1, 1, 1))
            this.foups.setMatrixAt(fo++, this.tmpM)
          }
          continue
        }
        const top = this.stationTop.get(node)!.y
        {
          // 집으러 왔으면 받침대에 FOUP 가 있어야 한다(처음 보는 정거장이면 놓여 있던 것으로)
          if (snap.kind === 'UNLOADING' && snap.foup === 'port' && !this.placed.has(node)) {
            this.placed.add(node)
            this.tilesDirty = true
          }
          // 집으면 받침대가 비고, 놓으면 받침대에 남는다
          if (snap.kind === 'UNLOADING' && snap.foup === 'vehicle' && this.placed.delete(node)) this.tilesDirty = true
          if (snap.kind === 'LOADING' && snap.foup === 'port' && !this.placed.has(node)) {
            this.placed.add(node)
            this.tilesDirty = true
          }
        }
        const downY = top + FOUP[1] / 2
        const heldY = restY + (downY - restY) * snap.hoist
        const gripY = heldY + FOUP[1] / 2 + 0.03
        const beltTop = bodyCenter + BODY[1] / 2 - 0.08
        this.tmpM.compose(this.tmpV.set(pose.x, gripY, pose.z), this.tmpQ, this.tmpS.set(1, 1, 1))
        this.grips.setMatrixAt(gr, this.tmpM)
        this.tmpM.compose(this.tmpV.set(pose.x, beltTop, pose.z), this.tmpQ, this.tmpS.set(1, Math.max(0.01, beltTop - gripY), 1))
        this.belts.setMatrixAt(gr++, this.tmpM)
        // 그리퍼에 매달린 FOUP 만 여기서 그린다. 받침대 위 FOUP 은 아래 placed 로 정거장 자리에 그린다(차를 따라가지 않게)
        if (snap.foup === 'vehicle') {
          this.tmpM.compose(this.tmpV.set(pose.x, heldY, pose.z), this.tmpQ, this.tmpS.set(1, 1, 1))
          this.foups.setMatrixAt(fo++, this.tmpM)
        }
      }
    }
    const q0 = this.tmpQ.identity()
    for (const node of this.placed) {
      const t = this.stationTop.get(node)
      if (!t) continue
      this.tmpM.compose(this.tmpV.set(t.x, t.y + FOUP[1] / 2, t.z), q0, this.tmpS.set(1, 1, 1))
      this.foups.setMatrixAt(fo++, this.tmpM)
    }
    this.commit(this.foups, fo)
    this.commit(this.grips, gr)
    this.commit(this.belts, gr)
    const tiles = this.stationTiles
    if (tiles && this.tilesDirty) {
      this.tilesDirty = false
      const full = this.colorOf(STATION_FULL)
      const empty = this.colorOf(STATION_EMPTY)
      for (const [node, i] of this.tileOf) tiles.setColorAt(i, this.placed.has(node) ? full : empty)
      tiles.instanceColor!.needsUpdate = true
    }
  }

  private commit(mesh: THREE.InstancedMesh, n: number) {
    mesh.count = n
    mesh.instanceMatrix.needsUpdate = true
    if (mesh.instanceColor) mesh.instanceColor.needsUpdate = true
  }

  private colorOf(hex: string): THREE.Color {
    let c = this.colorCache.get(hex)
    if (!c) {
      c = new THREE.Color(hex)
      this.colorCache.set(hex, c)
    }
    return c
  }

  get currentStats(): TourStats {
    return this.stats
  }

  get viewMode(): ViewMode {
    return this.mode
  }

  get isFlying(): boolean {
    return this.flying
  }

  /**
   * 탑승(따라 타기)을 끝내고 그 차량 바로 아래(조금 뒤, 바닥 눈높이)로 내려와 차량을 올려다본다 — 패널 ✕ · Esc.
   * 차량이 실시간 위치에 없으면 자유 시점으로만 돌아간다
   */
  leaveRide() {
    const i = this.rideId ? this.ids.indexOf(this.rideId) : -1
    const p = i >= 0 ? this.poses[i] : null
    if (p) {
      const back = 2.2
      const h = Math.hypot(p.dx, p.dz) || 1
      this.eye.set(p.x - (p.dx / h) * back, EYE_M, p.z - (p.dz / h) * back)
      this.yaw = Math.atan2(-p.dz, p.dx)
      this.pitch = 0
      this.flying = false
      this.vy = 0
      this.onFlyChange?.(false)
    }
    this.setMode('free')
  }

  // ---- 차량 번호(LABEL_FAR_M 안 가까운 차량부터 LABEL_MAX 개 — DOM 을 다시 쓴다, 겹치면 먼 쪽을 뺀다) ----
  private labelsOn = false
  private labelHost: HTMLElement | null = null
  private readonly labelPool: HTMLDivElement[] = []
  private readonly nearIdx: number[] = []
  private readonly labelV = new THREE.Vector3()

  /**
   * 차량 번호 표시 켜고 끄기. host = 캔버스 위에 겹친 요소(번호 칸을 그 안에 만든다). LABEL_FAR_M 안 가까운 차량부터 LABEL_MAX 개만 —
   * 5,000대 모두 붙이면 글자가 겹치고 느려진다
   */
  setLabels(on: boolean, host: HTMLElement | null) {
    this.labelsOn = on
    this.labelHost = host
    if (!on) for (const el of this.labelPool) el.style.display = 'none'
  }

  /** 매 프레임: 가까이 차량의 몸체 위 점을 화면 좌표로 옮겨 번호 칸을 둔다(카메라 뒤 · 화면 밖이면 숨김) */
  private placeLabels() {
    const host = this.labelHost
    if (!host) return
    const w = this.canvas.clientWidth
    const h = this.canvas.clientHeight
    let used = 0
    // 가까운 차량부터, 이미 둔 번호 칸과 겹치면 건너뛴다(먼 차량 번호가 뭉쳐 읽히지 않게)
    const order = this.nearIdx.slice().sort((a, b) => this.d2[a] - this.d2[b]).slice(0, LABEL_MAX)
    const boxes: number[] = []
    for (const i of order) {
      const p = this.poses[i]
      if (!p) continue
      this.labelV.set(p.x, p.y - VEHICLE_DROP_M + BODY[1] / 2 + 0.28, p.z).project(this.camera)
      if (this.labelV.z > 1 || this.labelV.z < -1 || Math.abs(this.labelV.x) > 1.1 || Math.abs(this.labelV.y) > 1.1) continue
      const sx = ((this.labelV.x + 1) / 2) * w
      const sy = ((1 - this.labelV.y) / 2) * h
      let hit = false
      for (let b = 0; b < boxes.length && !hit; b += 2) hit = Math.abs(boxes[b] - sx) < LABEL_W && Math.abs(boxes[b + 1] - sy) < LABEL_H
      if (hit) continue
      boxes.push(sx, sy)
      let el = this.labelPool[used]
      if (!el) {
        el = document.createElement('div')
        el.className = 'tour-label'
        host.appendChild(el)
        this.labelPool.push(el)
      }
      const id = this.ids[i]
      if (el.textContent !== id) el.textContent = id
      el.classList.toggle('selected', id === this.rideId)
      el.style.display = ''
      el.style.transform = `translate(${sx}px, ${sy}px) translate(-50%, -100%)`
      used++
    }
    for (let k = used; k < this.labelPool.length; k++) this.labelPool[k].style.display = 'none'
  }

  // ---- 미니맵 · 검색이 읽는 값 ----
  /** 맵 범위(장면 m) */
  get extent() {
    return this.idx.extent
  }

  /** 레일 경로마다(장면 좌표 점 [x, y, z]*) */
  forEachRailPath(fn: (pts: Float64Array) => void) {
    for (const p of this.idx.paths.values()) fn(p.pts)
  }

  /** 지금 그린 차량마다(ID · 장면 x · z · 관제 색) */
  forEachVehicle(fn: (id: string, x: number, z: number, color: string) => void) {
    for (let i = 0; i < this.ids.length; i++) fn(this.ids[i], this.poses[i].x, this.poses[i].z, this.colors[i])
  }

  /** 지금 그린 차량 ID */
  vehicleIds(): readonly string[] {
    return this.ids
  }

  /** 카메라 자리(장면 x · z)와 바라보는 방향(yaw, 라디안 — 자유 시점의 yaw 와 같은 뜻) */
  cameraView(): { x: number; z: number; yaw: number } {
    const p = this.camera.position
    this.camera.getWorldDirection(this.labelV)
    return { x: p.x, z: p.z, yaw: Math.atan2(-this.labelV.z, this.labelV.x) }
  }

  /** 그 자리(장면 x · z)로 옮긴다(2D 지도 누름) — 자유 시점 눈 자리 */
  moveTo(x: number, z: number) {
    if (this.mode === 'ride') this.setMode('free')
    this.eye.x = x
    this.eye.z = z
  }

  /** 지금 보이는 거리(m): 안개가 다 가리는 곳 — 카메라가 높을수록 멀리 */
  private viewFar(): number {
    return FOG_FAR + Math.max(0, this.camera.position.y - EYE_M) * FOG_PER_HEIGHT
  }

  /** 3D 조작(키 · 마우스) 켜고 끄기 — 모달이 떠 있는 동안 끈다(검색 칸에 쓰는 글자로 움직이지 않게) */
  setInputEnabled(on: boolean) {
    this.inputEnabled = on
    if (!on) {
      for (const k of Object.keys(this.keys)) this.keys[k] = false
      this.dragging = false
      if (document.pointerLockElement === this.canvas) void document.exitPointerLock()
    }
  }

  /** 이 차량이 지금 실시간 위치에 있는지(‹ › 로 고른 차량을 따라 탈 수 있는지) */
  hasVehicle(id: string): boolean {
    return this.ids.includes(id)
  }

  setMode(mode: ViewMode, rideId: string | null = null) {
    this.mode = mode
    this.rideId = mode === 'ride' ? rideId : null
    // 따라 타기를 새로 시작하면 카메라 방향은 그 차량 방향에서 바로 시작(placeCamera)
    this.rideYawFor = null
    if (mode !== 'free' && document.pointerLockElement === this.canvas) void document.exitPointerLock()
    this.onModeChange?.(mode)
  }

  private bindInput() {
    const down = (e: KeyboardEvent) => {
      if (!this.inputEnabled) return
      const t = e.target
      if (t instanceof HTMLInputElement || t instanceof HTMLTextAreaElement || t instanceof HTMLSelectElement) return
      if (MOVE_KEYS.has(e.code)) e.preventDefault()
      const first = !e.repeat && !this.keys[e.code]
      this.keys[e.code] = true
      if (!first) return
      const now = performance.now()
      if (e.code === 'Space' && this.mode === 'free') {
        // 한 번 = 점프(땅에 있을 때), 빠르게 두 번 = 날기 켜고 끄기
        if (now - this.lastSpace < 300) {
          this.flying = !this.flying
          this.vy = 0
          this.lastSpace = 0
          this.onFlyChange?.(this.flying)
        } else {
          this.lastSpace = now
          if (!this.flying && this.eye.y <= EYE_M + 1e-3) this.vy = JUMP_MPS
        }
      }
      if (e.code === 'KeyV' && this.mode === 'free') {
        if (document.pointerLockElement === this.canvas) void document.exitPointerLock()
        else void this.canvas.requestPointerLock()
      }
      if (e.code === 'KeyO') this.onRequestMap?.()
      const view = RIDE_VIEW_KEYS[e.code]
      if (view && this.mode === 'ride') this.rideView = view
      if (e.code === 'Escape' && this.mode === 'ride') this.leaveRide()
      else if (e.code === 'Escape' && this.mode !== 'free') this.setMode('free')
      if (e.code === 'KeyR') {
        this.resetView()
        this.onFlyChange?.(false)
        if (this.mode !== 'free') this.setMode('free')
      }
    }
    const up = (e: KeyboardEvent) => {
      this.keys[e.code] = false
    }
    const blur = () => {
      for (const k of Object.keys(this.keys)) this.keys[k] = false
    }
    const move = (e: PointerEvent) => {
      if (document.pointerLockElement !== this.canvas && !this.dragging) return
      this.yaw -= e.movementX * 0.0025
      this.pitch = Math.max(-1.5, Math.min(1.5, this.pitch - e.movementY * 0.0025))
    }
    const pdown = (e: PointerEvent) => {
      if (!this.inputEnabled) return
      if (document.pointerLockElement !== this.canvas) this.dragging = true
      this.downAt = [e.clientX, e.clientY]
    }
    const pup = (e: PointerEvent) => {
      this.dragging = false
      if (this.downAt && Math.hypot(e.clientX - this.downAt[0], e.clientY - this.downAt[1]) < 4) this.pick(e)
      this.downAt = null
    }
    window.addEventListener('keydown', down)
    window.addEventListener('keyup', up)
    window.addEventListener('blur', blur)
    this.canvas.addEventListener('pointermove', move)
    this.canvas.addEventListener('pointerdown', pdown)
    window.addEventListener('pointerup', pup)
    const ro = new ResizeObserver(() => this.resize())
    ro.observe(this.canvas.parentElement ?? this.canvas)
    this.unbind = () => {
      window.removeEventListener('keydown', down)
      window.removeEventListener('keyup', up)
      window.removeEventListener('blur', blur)
      this.canvas.removeEventListener('pointermove', move)
      this.canvas.removeEventListener('pointerdown', pdown)
      window.removeEventListener('pointerup', pup)
      ro.disconnect()
    }
  }

  /** 누른 차량(가까이 · 중간 · 멀리 인스턴스) → 탑승 보기 */
  private pick(e: PointerEvent) {
    if (document.pointerLockElement === this.canvas) return
    const r = this.canvas.getBoundingClientRect()
    const ndc = new THREE.Vector2(((e.clientX - r.left) / r.width) * 2 - 1, -((e.clientY - r.top) / r.height) * 2 + 1)
    this.raycaster.setFromCamera(ndc, this.camera)
    const order: [THREE.InstancedMesh, number][] = [[this.nearBody, 0], [this.midBody, 1], [this.far, 2]]
    for (const [mesh, tier] of order) {
      if (mesh.count === 0) continue
      mesh.computeBoundingSphere()
      const hit = this.raycaster.intersectObject(mesh, false)[0]
      if (hit?.instanceId === undefined) continue
      let seen = -1
      for (let i = 0; i < this.ids.length; i++) {
        if (this.tiers[i] === tier && ++seen === hit.instanceId) {
          const id = this.ids[i]
          this.setMode('ride', id)
          this.onPickVehicle?.(id)
          return
        }
      }
    }
  }

  private resize() {
    const host = this.canvas.parentElement ?? this.canvas
    const w = host.clientWidth
    const h = host.clientHeight
    if (w === 0 || h === 0) return
    this.renderer.setSize(w, h, false)
    this.camera.aspect = w / h
    this.camera.updateProjectionMatrix()
  }

  private readonly loop = (now: number) => {
    if (this.disposed) return
    this.raf = requestAnimationFrame(this.loop)
    // 고정(frameMs > 0)이면 그보다 자주 그리지 않는다 — 다음 그릴 시각을 frameMs 칸에 맞춰 밀어 120 Hz 에서도 일정한 박자로(흔들림 1 ms 여유).
    // 가변(frameMs = 0)이면 화면 프레임마다 그린다
    const fm = this.frameMs
    if (fm > 0 && this.last && now - this.last < fm - 1) return
    const dt = Math.min(0.1, this.last ? (now - this.last) / 1000 : 0)
    this.last = fm > 0 && this.last && now - this.last < fm * 2 ? this.last + fm * Math.floor((now - this.last + 1) / fm) : now
    this.step(dt)
    // 차량(가까이 · 중간)은 레일 위 구간을 따라, 이재 그림(호이스트 오르내림)은 시간에 따라 매 프레임 다시 놓는다
    if (this.ids.length > 0) {
      this.animateVehicles(now)
      this.fillTransfers()
    }
    this.placeCamera(dt)
    if (this.decorOn) this.decor?.update(this.camera.position, this.viewFar())
    // 정거장(바닥 칸/표시 띠 · 받침): 전부 안개 밖이면 그리지 않는다
    const sb = this.stationTiles?.boundingSphere
    if (sb && this.stationTiles && this.stationTables) {
      const cam = this.camera.position
      const reach = this.viewFar() + CULL_MARGIN_M + sb.radius
      this.stationTiles.visible = this.stationTables.visible = sb.center.distanceToSquared(cam) <= reach * reach
    }
    // 약한 자동 품질: 그린 간격이 한동안 예산을 넘으면 꾸밈의 자세한 부분 거리 → 화면 배율 순으로 한 단계씩(되돌리기도 한 단계씩)
    const level = this.quality.push(this.drawnAt ? now - this.drawnAt : 0, fm > 0 ? fm : 1000 / QUALITY_BUDGET_FPS)
    this.drawnAt = now
    if (level !== this.qualityLevel) this.applyQuality(level)
    // 경고등: 이상 차량의 켜진 등을 그리기 시계에 맞춰 보였다 숨긴다(TOUR_BEACON_BLINK_HZ)
    const blink = beaconOn(now, TOUR_BEACON_BLINK_HZ)
    this.beaconNear.visible = blink && this.beaconNear.count > 0
    this.beaconMid.visible = blink && this.beaconMid.count > 0
    const fog = this.scene.fog as THREE.Fog
    fog.far = this.viewFar()
    fog.near = Math.min(FOG_NEAR, fog.far * 0.3) + (fog.far - FOG_FAR) * 0.3
    this.renderer.render(this.scene, this.camera)
    if (this.labelsOn) this.placeLabels()
  }

  /** 자동 품질 단계 적용: 꾸밈 자세한 부분 거리 · 화면 배율(차량 LOD · 레일은 그대로) */
  private applyQuality(level: number) {
    this.qualityLevel = level
    if (this.decor) this.decor.detailM = TOUR_QUALITY_DETAIL_M[level]
    const ratio = Math.min(window.devicePixelRatio, TOUR_QUALITY_PIXEL_RATIO[level])
    if (this.renderer.getPixelRatio() !== ratio) {
      this.renderer.setPixelRatio(ratio)
      this.resize()
    }
    if (import.meta.env.DEV) console.info(`[tour] 품질 단계 ${level}: 자세한 부분 ${TOUR_QUALITY_DETAIL_M[level]} m · 화면 배율 ${ratio}`)
  }

  /** 걷기: WASD · 방향키, Shift 달리기, Space 점프. 날기(Space 두 번): Space 위 · C(Q) 아래, 땅에 닿으면 걷기로. 레일과는 부딪치지 않는다 */
  private step(dt: number) {
    if (dt <= 0 || this.mode === 'ride') return
    const k = this.keys
    const f = (k.KeyW || k.ArrowUp ? 1 : 0) - (k.KeyS || k.ArrowDown ? 1 : 0)
    const s = (k.KeyD || k.ArrowRight ? 1 : 0) - (k.KeyA || k.ArrowLeft ? 1 : 0)
    const shift = k.ShiftLeft || k.ShiftRight
    const fx = Math.cos(this.yaw)
    const fz = -Math.sin(this.yaw)
    const len = Math.hypot(f, s) || 1
    const speed = (shift ? FAST_MPS : MOVE_MPS) * (this.flying ? 1.5 : 1) * dt
    this.eye.x += ((f * fx - s * fz) / len) * speed
    this.eye.z += ((f * fz + s * fx) / len) * speed
    if (this.flying) {
      const vz = (k.Space ? 1 : 0) - (k.KeyC || k.KeyQ ? 1 : 0)
      this.eye.y = Math.min(MAX_Y, this.eye.y + vz * LIFT_MPS * (shift ? 3 : 1.5) * dt)
      if (this.eye.y <= EYE_M) {
        this.eye.y = EYE_M
        this.flying = false
        this.onFlyChange?.(false)
      }
      return
    }
    this.vy -= GRAVITY * dt
    this.eye.y += this.vy * dt
    if (this.eye.y <= EYE_M) {
      this.eye.y = EYE_M
      this.vy = 0
    }
  }

  private placeCamera(dt: number) {
    if (this.mode === 'ride' && this.rideId) {
      const i = this.ids.indexOf(this.rideId)
      const p = i >= 0 ? this.poses[i] : null
      if (p) {
        // 차량 뒤 · 조금 아래에서 앞쪽을 본다(레일을 따라 같이 움직임). 카메라는 차량의 그린 자리(p.x · p.z)를 축으로 돌고, 보는 방향만
        // 차량 방향을 짧게 따라간다(followYaw) — 차량 방향을 그대로 쓰면 방향이 한 번에 바뀌는 프레임(분기 · 꺾인 노드 · 새 자리)에
        // 4.5 m 뒤의 카메라가 한 프레임에 옆으로 튄다. 차량은 늘 화면 같은 자리에 있다
        const h = Math.hypot(p.dx, p.dz)
        if (h > 0) {
          const target = Math.atan2(-p.dz, p.dx)
          if (this.rideYawFor !== this.rideId) {
            this.rideYawFor = this.rideId
            this.rideYaw.yaw = target
            this.rideYaw.vel = 0
          } else followYaw(this.rideYaw, target, dt)
        }
        const dx = Math.cos(this.rideYaw.yaw) * h
        const dz = -Math.sin(this.rideYaw.yaw) * h
        // 몸체 가운데 높이
        const by = p.y - VEHICLE_DROP_M
        if (this.rideView === 'side') {
          // 측면: 진행 방향 왼쪽 4.5 m · 몸체보다 조금 아래에서 차량을 본다
          this.camera.position.set(p.x - dz * 4.5, by - 0.5, p.z + dx * 4.5)
          this.camera.lookAt(p.x, by, p.z)
        } else if (this.rideView === 'front') {
          // 앞면: 차량 앞 4.5 m 에서 돌아서 차량을 본다
          this.camera.position.set(p.x + dx * 4.5, by - 0.9, p.z + dz * 4.5)
          this.camera.lookAt(p.x, by - 0.2, p.z)
        } else if (this.rideView === 'top') {
          // 부감: 차량 뒤 4 m · 7 m 위에서 내려다본다(천장은 아래쪽 면만 그려 위에서는 가리지 않는다)
          this.camera.position.set(p.x - dx * 4, by + 7, p.z - dz * 4)
          this.camera.lookAt(p.x + dx * 1.5, by, p.z + dz * 1.5)
        } else {
          this.camera.position.set(p.x - dx * 4.5, by - 0.9, p.z - dz * 4.5)
          this.camera.lookAt(p.x + dx * 6, by - 0.2, p.z + dz * 6)
        }
        return
      }
    }
    const e = this.eye
    this.camera.position.copy(e)
    this.camera.lookAt(e.x + Math.cos(this.yaw) * Math.cos(this.pitch), e.y + Math.sin(this.pitch), e.z - Math.sin(this.yaw) * Math.cos(this.pitch))
  }

  /** 측정용(개발 빌드): 날기로 이 높이(m)에 둔다 */
  debugFly(y: number) {
    this.setMode('free')
    this.flying = true
    this.eye.y = Math.min(MAX_Y, Math.max(EYE_M, y))
    this.onFlyChange?.(true)
  }

  dispose() {
    this.disposed = true
    for (const el of this.labelPool) el.remove()
    cancelAnimationFrame(this.raf)
    this.unbind()
    if (document.pointerLockElement === this.canvas) void document.exitPointerLock()
    this.scene.traverse((o) => {
      const m = o as THREE.Mesh
      m.geometry?.dispose()
      const mat = m.material as THREE.Material | THREE.Material[] | undefined
      if (Array.isArray(mat)) mat.forEach((x) => x.dispose())
      else mat?.dispose()
    })
    this.decor?.dispose()
    this.floorPlain?.dispose()
    this.floorFab?.dispose()
    this.renderer.dispose()
  }
}
