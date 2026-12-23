// DSH-514 P2 OHT 3D 모델 — 모식도(ohtParts.ts 치수)를 three.js 객체로 만들고, 부품 ID 매핑 · 상태 색 · 선택 강조 · 고르기를 다룬다.
// 렌더러 · DOM · 카메라 조작은 없다(ohtModelEngine.ts) — Node 검사 스크립트가 모델 구조 · 고르기를 그대로 확인한다.
//
// 부품 하나 = Group 하나(userData.partId · 이름 `oht-part-<id>`), 그 안의 메시는 부품마다 재료 하나를 같이 쓴다(색을 바꿀 때 재료 하나만).
// 실제 GLB/GLTF로 바꿀 때는 buildSchematic 대신 불러온 장면을 indexParts에 넘기면 같은 매핑 · 색 · 고르기를 쓴다.
import * as THREE from 'three'

import {
  OHT_CONTEXT_PRIMS,
  OHT_PART_IDS,
  OHT_PART_NAME_PREFIX,
  OHT_PART_TONE_STYLE,
  OHT_SCHEMATIC,
  OHT_SELECTION_COLOR,
  partIdOf,
  type OhtPartId,
  type OhtPartStatuses,
  type Prim,
} from './ohtParts.ts'

export interface OhtPartNode {
  id: OhtPartId
  /** 부품 객체(고르기 결과를 이 객체까지 올라가 찾는다) */
  object: THREE.Object3D
  /** 이 부품의 메시들 — 고르기 대상 */
  meshes: THREE.Mesh[]
  /** 이 부품의 재료(상태 색 · 강조) — 이 부품만 쓴다(같이 쓰던 재료는 복제) */
  materials: (THREE.Material & { color: THREE.Color; emissive?: THREE.Color; emissiveIntensity?: number })[]
  /** 색을 바꿀 수 없는 재료 수(color 없음 — GLB 교체 때 확인용, 모식도는 0) */
  untinted: number
  /** 선택 테두리(평소 숨김) */
  outline: THREE.LineSegments
}

export interface OhtModel {
  root: THREE.Group
  parts: Map<OhtPartId, OhtPartNode>
  /** 고르기 대상 메시 전부(참고 도형 제외) */
  pickables: THREE.Mesh[]
  dispose(): void
}

/** 도형 하나(가운데 원점). segments: 원기둥 · 구의 둘레 칸 수 — 차량 수천 대를 그리는 지도는 줄여 쓴다 */
export function geometryOf(p: Prim, segments = 20): THREE.BufferGeometry {
  if (p.shape === 'box') return new THREE.BoxGeometry(...p.size)
  if (p.shape === 'sphere') return new THREE.SphereGeometry(p.radius, Math.max(6, Math.round((segments * 4) / 5)), Math.max(4, Math.round((segments * 3) / 5)))
  const g = new THREE.CylinderGeometry(p.radius, p.radius, p.length, segments)
  // CylinderGeometry는 Y축 — 축에 맞춰 눕힌다
  if (p.axis === 'x') g.rotateZ(Math.PI / 2)
  else if (p.axis === 'z') g.rotateX(Math.PI / 2)
  return g
}

/** 모식도 장면: 부품 그룹 6개 + 고를 수 없는 참고 레일 */
export function buildSchematic(): THREE.Group {
  const root = new THREE.Group()
  root.name = 'oht-schematic'
  const railMat = new THREE.MeshStandardMaterial({ color: '#d5dbe3', roughness: 0.9 })
  for (const p of OHT_CONTEXT_PRIMS) {
    const m = new THREE.Mesh(geometryOf(p), railMat)
    m.position.set(...p.at)
    m.name = 'oht-context-rail'
    root.add(m)
  }
  for (const id of OHT_PART_IDS) {
    const g = new THREE.Group()
    g.name = `${OHT_PART_NAME_PREFIX}${id}`
    g.userData.partId = id
    const mat = new THREE.MeshStandardMaterial({ roughness: 0.65, metalness: 0.05 })
    for (const p of OHT_SCHEMATIC[id]) {
      const m = new THREE.Mesh(geometryOf(p), mat)
      m.position.set(...p.at)
      g.add(m)
    }
    root.add(g)
  }
  return root
}

/** 색을 바꿀 수 있는 재료(color가 있는 재료 — Standard · Lambert · Phong · Basic 등). 발광은 있는 재료만 */
type TintMaterial = THREE.Material & { color: THREE.Color; emissive?: THREE.Color; emissiveIntensity?: number }
const isTintable = (m: THREE.Material): m is TintMaterial => (m as Partial<TintMaterial>).color instanceof THREE.Color

const materialsOf = (m: THREE.Mesh): THREE.Material[] => (Array.isArray(m.material) ? m.material : [m.material])

/** 부품 객체 아래의 메시(안에 다른 부품이 들어 있으면 그 부품 쪽은 빼고) */
function ownMeshes(o: THREE.Object3D, isOtherPart: (x: THREE.Object3D) => boolean): THREE.Mesh[] {
  const out: THREE.Mesh[] = []
  const walk = (x: THREE.Object3D) => {
    if (x !== o && isOtherPart(x)) return
    if ((x as THREE.Mesh).isMesh) out.push(x as THREE.Mesh)
    for (const c of x.children) walk(c)
  }
  walk(o)
  return out
}

/**
 * 부품 ID가 붙은 객체를 찾아 매핑을 만든다(모식도 · 나중의 GLB 공통). 같은 ID가 두 번 나오면 처음 것만.
 * GLB에서 흔한 경우도 맞춘다: 여러 부품(또는 부품 아닌 메시)이 같은 재료를 쓰면 부품마다 복제해 서로 색이 번지지 않게,
 * 부품 안에 다른 부품이 들어 있으면 바깥 부품의 메시 · 재료 · 테두리에서 안쪽 부품을 뺀다.
 */
export function indexParts(root: THREE.Object3D): OhtModel {
  const nodes = new Map<OhtPartId, THREE.Object3D>()
  root.traverse((o) => {
    const id = partIdOf(o)
    if (id && !nodes.has(id)) nodes.set(id, o)
  })
  const partObjects = new Set(nodes.values())
  const meshesById = new Map<OhtPartId, THREE.Mesh[]>()
  for (const [id, o] of nodes) meshesById.set(id, ownMeshes(o, (x) => partObjects.has(x)))

  // 재료를 쓰는 쪽(부품 ID · 부품 아님)을 센다 — 둘 이상이면 부품마다 복제
  const owner = new Map<THREE.Mesh, string>()
  for (const [id, ms] of meshesById) for (const m of ms) owner.set(m, id)
  const users = new Map<THREE.Material, Set<string>>()
  const originals = new Set<THREE.Material>()
  root.traverse((o) => {
    if (!(o as THREE.Mesh).isMesh) return
    for (const mat of materialsOf(o as THREE.Mesh)) {
      originals.add(mat)
      const set = users.get(mat) ?? new Set<string>()
      set.add(owner.get(o as THREE.Mesh) ?? '')
      users.set(mat, set)
    }
  })

  const parts = new Map<OhtPartId, OhtPartNode>()
  for (const [id, o] of nodes) {
    const meshes = meshesById.get(id)!
    const clones = new Map<THREE.Material, THREE.Material>()
    const own = (mat: THREE.Material) => {
      if ((users.get(mat)?.size ?? 0) <= 1) return mat
      let c = clones.get(mat)
      if (!c) {
        c = mat.clone()
        clones.set(mat, c)
      }
      return c
    }
    for (const m of meshes) m.material = Array.isArray(m.material) ? m.material.map(own) : own(m.material)
    const all = [...new Set(meshes.flatMap(materialsOf))]
    const materials = all.filter(isTintable)
    const untinted = all.length - materials.length

    // 선택 테두리: 부품 메시마다 모서리 선(평소 숨김). 깊이 검사 끔 — 다른 부품 뒤에 있어도 선택한 자리가 보인다
    const outline = new THREE.LineSegments(
      new THREE.BufferGeometry(),
      new THREE.LineBasicMaterial({ color: OHT_SELECTION_COLOR, depthTest: false, transparent: true, opacity: 0.9 }),
    )
    const pts: number[] = []
    const v = new THREE.Vector3()
    o.updateWorldMatrix(true, true)
    const inv = o.matrixWorld.clone().invert()
    for (const m of meshes) {
      const edges = new THREE.EdgesGeometry(m.geometry, 30)
      const pos = edges.getAttribute('position')
      const toLocal = inv.clone().multiply(m.matrixWorld)
      for (let i = 0; i < pos.count; i++) {
        v.fromBufferAttribute(pos, i).applyMatrix4(toLocal)
        pts.push(v.x, v.y, v.z)
      }
      edges.dispose()
    }
    outline.geometry.setAttribute('position', new THREE.Float32BufferAttribute(pts, 3))
    outline.visible = false
    outline.renderOrder = 2
    outline.name = `${o.name || id}-outline`
    outline.raycast = () => {} // 테두리는 고르기 대상이 아니다
    o.add(outline)
    parts.set(id, { id, object: o, meshes, materials, untinted, outline })
  }
  const pickables = [...parts.values()].flatMap((p) => p.meshes)
  return {
    root: root as THREE.Group,
    parts,
    pickables,
    dispose() {
      // 같은 재료 · 형상을 여러 메시가 쓰므로 한 번씩만. 복제 전 원래 재료(이제 아무도 안 쓸 수 있음) · 재료의 텍스처도
      const geos = new Set<THREE.BufferGeometry>()
      const mats = new Set<THREE.Material>(originals)
      root.traverse((o) => {
        const m = o as THREE.Mesh
        if (m.geometry) geos.add(m.geometry)
        if (m.material) materialsOf(m).forEach((x) => mats.add(x))
      })
      const textures = new Set<THREE.Texture>()
      for (const mat of mats) for (const val of Object.values(mat)) if ((val as THREE.Texture | null)?.isTexture) textures.add(val as THREE.Texture)
      geos.forEach((g) => g.dispose())
      mats.forEach((x) => x.dispose())
      textures.forEach((t) => t.dispose())
      parts.clear()
    },
  }
}

export function buildOhtModel(): OhtModel {
  return indexParts(buildSchematic())
}

const selectionEmissive = new THREE.Color(OHT_SELECTION_COLOR)
const black = new THREE.Color(0x000000)

/** 상태 색 · 선택 강조를 모델에 반영. 선택한 부품: 강조색 발광 + 테두리. 상태 색은 선택과 상관없이 그대로(선택이 상태를 가리지 않게) */
export function applyAppearance(model: OhtModel, statuses: OhtPartStatuses, selected: OhtPartId | null): void {
  for (const [id, p] of model.parts) {
    const on = id === selected
    for (const m of p.materials) {
      m.color.set(OHT_PART_TONE_STYLE[statuses[id]].color)
      // 발광이 없는 재료(Lambert 외 Basic 등)는 테두리로만 강조
      if (m.emissive) {
        m.emissive.copy(on ? selectionEmissive : black)
        m.emissiveIntensity = on ? 0.45 : 0
      }
    }
    p.outline.visible = on
  }
}

/** 객체와 그 위 객체가 모두 보이는지(Raycaster는 visible을 보지 않는다) */
function shown(o: THREE.Object3D | null): boolean {
  for (; o; o = o.parent) if (!o.visible) return false
  return true
}

/**
 * 광선이 처음 맞힌 (보이는) 것이 부품이면 그 ID. 처음 맞힌 것이 부품이 아닌 도형(참고 레일 등)이거나 아무것도 없으면 null —
 * 레일을 눌렀는데 그 뒤에 가려진 부품이 골라지지 않게 한다(GLB로 바꿔도 부품 아닌 객체는 같은 규칙). 숨긴 메시(GLB의 충돌 · 보조 메시)는 건너뛴다
 */
export function pickPart(model: OhtModel, raycaster: THREE.Raycaster): OhtPartId | null {
  const first = raycaster.intersectObject(model.root, true).find((h) => shown(h.object))
  let o: THREE.Object3D | null = first?.object ?? null
  while (o) {
    const id = partIdOf(o)
    if (id) return id
    o = o.parent
  }
  return null
}

/** 부품의 월드 경계 가운데(브라우저 확인 · 이름표 위치용) */
export function partCenter(model: OhtModel, id: OhtPartId): THREE.Vector3 | null {
  const p = model.parts.get(id)
  if (!p) return null
  const box = new THREE.Box3()
  for (const m of p.meshes) box.expandByObject(m)
  return box.isEmpty() ? null : box.getCenter(new THREE.Vector3())
}
