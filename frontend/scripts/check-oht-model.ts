// DSH-514 P2 OHT 3D 모델 검사 — 부품 ID 계약 · 3D 객체 ↔ 부품 매핑 · 상태 색 · 선택 강조 · 고르기 · 처음 구도 · 자원 해제. 실행: npm run test:map
// 렌더러 · DOM 없이 three.js 객체와 광선만 쓴다(그리기 · 브라우저 조작은 브라우저 확인 몫).
// 상태 값(ok · warn · error)은 색 매핑을 보려는 **시험용 입력**이며 실제 부품 상태가 아니다 — 화면 기본값은 모두 unknown.
import assert from 'node:assert/strict'
import * as THREE from 'three'

import { applyAppearance, buildOhtModel, indexParts, partCenter, pickPart } from '../src/map/oht3d/ohtModel.ts'
import {
  OHT_BODY,
  OHT_BODY_BOXES,
  OHT_FOV_DEG,
  OHT_MODEL_META,
  OHT_PARTS,
  OHT_PART_IDS,
  OHT_PART_TONE_STYLE,
  OHT_SCHEMATIC,
  OHT_SELECTION_COLOR,
  OHT_VIEW_DIR,
  boundingSphere,
  fitBoxDistance,
  fitDistance,
  isOhtPartId,
  normalizePartStatuses,
  partIdOf,
  schematicBounds,
  unknownPartStatuses,
  type OhtPartId,
  type OhtPartStatuses,
} from '../src/map/oht3d/ohtParts.ts'
import { OHT_PART_LOG_TYPES, partLogTypes } from '../src/map/oht3d/ohtPartLogs.ts'
import { logDataSchemas } from '../src/types/log-data-schema.ts'

let passed = 0
function check(name: string, fn: () => void) {
  fn()
  passed++
  console.log(`ok - ${name}`)
}

/** 시험용 상태(실제 데이터 아님) */
const FIXTURE_STATUSES: OhtPartStatuses = { drive: 'ok', hoist: 'warn', gripper: 'error', sensor: 'unknown', comm: 'ok', control: 'warn' }

check('부품 ID 6개 · 순서 · 중복 없음, 부품 목록과 같은 ID', () => {
  assert.deepEqual([...OHT_PART_IDS], ['drive', 'hoist', 'gripper', 'sensor', 'comm', 'control'])
  assert.equal(new Set(OHT_PART_IDS).size, 6)
  assert.deepEqual(
    OHT_PARTS.map((p) => p.id),
    [...OHT_PART_IDS],
  )
  assert.deepEqual(
    OHT_PARTS.map((p) => p.name),
    ['주행부', '승강부', '그리퍼', '센서', '통신', '제어부'],
  )
  for (const id of OHT_PART_IDS) assert.ok(OHT_SCHEMATIC[id].length > 0, `${id} 도형 없음`)
})

check('DSH-524 지도 OHT 와 같은 몸체: 주행 · 센서(앞 띠) · 승강 · 그리퍼 상자가 지도 정의 그대로(그리퍼만 아래로 내림), 몸체 크기 안', () => {
  const box = (id: (typeof OHT_BODY_BOXES)[number]['part']) => OHT_BODY_BOXES.find((b) => b.part === id)!
  assert.deepEqual(OHT_BODY_BOXES.map((b) => b.part), ['drive', 'sensor', 'hoist', 'gripper'])
  for (const id of ['drive', 'sensor', 'hoist'] as const) {
    assert.deepEqual(OHT_SCHEMATIC[id][0], { shape: 'box', size: box(id).size, at: box(id).at }, id)
  }
  const g = OHT_SCHEMATIC.gripper[0]
  assert.equal(g.shape, 'box')
  if (g.shape === 'box') {
    assert.deepEqual(g.size, box('gripper').size)
    assert.deepEqual([g.at[0], g.at[2]], [box('gripper').at[0], box('gripper').at[2]])
    assert.ok(g.at[1] < box('gripper').at[1], '상세는 그리퍼를 내려 그린다')
  }
  for (const b of OHT_BODY_BOXES) {
    assert.ok(Math.abs(b.at[0]) + b.size[0] / 2 <= OHT_BODY.length / 2 + 1e-9, `${b.part} 앞뒤`)
    assert.ok(Math.abs(b.at[1]) + b.size[1] / 2 <= OHT_BODY.height / 2 + 1e-9, `${b.part} 높이`)
    assert.ok(b.size[2] / 2 <= OHT_BODY.width / 2 + 1e-9, `${b.part} 좌우`)
  }
})

check('부품 ID 판별 · 객체 표시 규칙(userData.partId 먼저, 이름 oht-part-<id>), 모르는 값은 null', () => {
  assert.ok(isOhtPartId('gripper'))
  for (const v of ['Gripper', 'wheel', '', null, undefined, 3]) assert.equal(isOhtPartId(v), false)
  assert.equal(partIdOf({ userData: { partId: 'hoist' } }), 'hoist')
  assert.equal(partIdOf({ name: 'oht-part-comm' }), 'comm')
  assert.equal(partIdOf({ name: 'oht-part-sensor', userData: { partId: 'control' } }), 'control')
  assert.equal(partIdOf({ name: 'oht-part-wheel' }), null)
  assert.equal(partIdOf({ name: 'drive' }), null)
  assert.equal(partIdOf({ name: 'oht-part-drive-outline' }), null)
})

check('기본 상태는 모두 확인 불가 · 받은 상태는 6개로 채우되 모르는 값은 확인 불가(정상으로 만들지 않음)', () => {
  const u = unknownPartStatuses()
  assert.deepEqual(Object.keys(u), [...OHT_PART_IDS])
  assert.ok(Object.values(u).every((t) => t === 'unknown'))
  assert.deepEqual(normalizePartStatuses(null), u)
  const n = normalizePartStatuses({ hoist: 'error', gripper: 'broken', wheel: 'ok', sensor: undefined })
  assert.equal(n.hoist, 'error')
  assert.equal(n.gripper, 'unknown')
  assert.equal(n.sensor, 'unknown')
  assert.equal(n.drive, 'unknown')
  assert.ok(!('wheel' in n))
})

check('상태 색 · 이름: 네 값 모두 다른 색, 확인 불가는 정상(초록)과 다름, 선택 강조색은 상태 색과 다름', () => {
  const colors = Object.values(OHT_PART_TONE_STYLE).map((s) => s.color.toLowerCase())
  assert.equal(new Set(colors).size, 4)
  assert.notEqual(OHT_PART_TONE_STYLE.unknown.color, OHT_PART_TONE_STYLE.ok.color)
  assert.ok(!colors.includes(OHT_SELECTION_COLOR.toLowerCase()))
  assert.deepEqual(
    Object.fromEntries(Object.entries(OHT_PART_TONE_STYLE).map(([k, v]) => [k, v.label])),
    { ok: '정상', warn: '주의', error: '이상', unknown: '확인 불가' },
  )
})

check('모델 설명: 개념 모식도 안내 문구', () => {
  assert.equal(OHT_MODEL_META.disclaimer, '부품 분류 이해를 위한 개념 모식도이며, 실제 장비의 형상·치수·부품 위치와 다를 수 있습니다.')
  assert.equal(OHT_MODEL_META.kind, 'concept-schematic')
})

check('3D 객체 ↔ 부품 매핑: 부품 6개 그룹, 메시 수 = 모식도 도형 수, 모든 고르기 대상이 자기 부품으로, 참고 레일은 부품 아님', () => {
  const model = buildOhtModel()
  assert.deepEqual([...model.parts.keys()], [...OHT_PART_IDS])
  let total = 0
  for (const id of OHT_PART_IDS) {
    const p = model.parts.get(id)!
    assert.equal(p.object.name, `oht-part-${id}`)
    assert.equal(p.object.userData.partId, id)
    assert.equal(p.meshes.length, OHT_SCHEMATIC[id].length, `${id} 메시 수`)
    assert.equal(p.materials.length, 1, `${id} 재료 하나`)
    assert.equal(p.untinted, 0, `${id} 색을 바꿀 수 없는 재료 없음`)
    for (const m of p.meshes) {
      let o: THREE.Object3D | null = m
      let found: OhtPartId | null = null
      while (o && !found) {
        found = partIdOf(o)
        o = o.parent
      }
      assert.equal(found, id)
    }
    total += p.meshes.length
  }
  assert.equal(model.pickables.length, total)
  // 부품에 속하지 않은 메시(참고 레일)는 고르기 대상이 아니다
  const loose: THREE.Mesh[] = []
  model.root.traverse((o) => {
    if ((o as THREE.Mesh).isMesh && !model.pickables.includes(o as THREE.Mesh)) loose.push(o as THREE.Mesh)
  })
  assert.equal(loose.length, 1)
  assert.equal(loose[0].name, 'oht-context-rail')
  model.dispose()
})

check('GLB 교체 계약: 이름 · userData만 맞으면 다른 장면도 같은 매핑(같은 ID 두 번이면 처음 것)', () => {
  const root = new THREE.Group()
  const mat = new THREE.MeshStandardMaterial()
  const a = new THREE.Mesh(new THREE.BoxGeometry(), mat)
  a.name = 'oht-part-drive' // 메시 자체가 부품
  const b = new THREE.Group()
  b.userData.partId = 'gripper'
  b.add(new THREE.Mesh(new THREE.BoxGeometry(), mat))
  const dup = new THREE.Mesh(new THREE.BoxGeometry(), mat)
  dup.name = 'oht-part-drive'
  root.add(a, b, dup)
  const m = indexParts(root)
  assert.deepEqual([...m.parts.keys()].sort(), ['drive', 'gripper'])
  assert.equal(m.parts.get('drive')!.object, a)
  m.dispose()
})

check('GLB 교체 대비: 재료를 같이 쓰면 부품마다 복제(색 번짐 없음), 부품 안의 부품은 바깥 부품에서 뺌, 숨긴 메시는 고르기에서 건너뜀, 색 없는 재료는 셈, 텍스처도 해제', () => {
  const root = new THREE.Group()
  const shared = new THREE.MeshStandardMaterial({ map: new THREE.Texture() })
  const drive = new THREE.Group()
  drive.name = 'oht-part-drive'
  const driveBody = new THREE.Mesh(new THREE.BoxGeometry(1, 1, 1), shared)
  drive.add(driveBody)
  // 주행부 안에 들어 있는 센서(중첩)
  const sensor = new THREE.Mesh(new THREE.BoxGeometry(0.2, 0.2, 0.2), shared)
  sensor.name = 'oht-part-sensor'
  sensor.position.set(0, 0, 2)
  drive.add(sensor)
  // 같은 재료를 쓰는 부품 아닌 메시 · 색 없는 재료를 쓰는 부품
  const deco = new THREE.Mesh(new THREE.BoxGeometry(), shared)
  deco.position.set(5, 0, 0)
  const comm = new THREE.Mesh(new THREE.BoxGeometry(), new THREE.ShaderMaterial())
  comm.name = 'oht-part-comm'
  comm.position.set(-5, 0, 0)
  // 그리퍼 앞을 가리는 숨긴 메시(충돌용 등)
  const gripper = new THREE.Mesh(new THREE.BoxGeometry(), new THREE.MeshLambertMaterial())
  gripper.name = 'oht-part-gripper'
  gripper.position.set(0, -5, 0)
  const hiddenBlocker = new THREE.Mesh(new THREE.BoxGeometry(3, 0.1, 3), new THREE.MeshBasicMaterial())
  hiddenBlocker.position.set(0, -4, 0)
  hiddenBlocker.visible = false
  root.add(drive, deco, comm, gripper, hiddenBlocker)
  const m = indexParts(root)
  // 중첩: 주행부 메시에 센서가 없다
  assert.deepEqual(m.parts.get('drive')!.meshes, [driveBody])
  assert.deepEqual(m.parts.get('sensor')!.meshes, [sensor])
  // 복제: 주행부 · 센서 · 장식이 서로 다른 재료
  const dMat = driveBody.material as THREE.Material
  const sMat = sensor.material as THREE.Material
  assert.notEqual(dMat, sMat)
  assert.notEqual(dMat, deco.material)
  applyAppearance(m, { ...unknownPartStatuses(), drive: 'error' }, 'drive')
  assert.equal(`#${(sMat as THREE.MeshStandardMaterial).color.getHexString()}`, OHT_PART_TONE_STYLE.unknown.color)
  assert.equal((sMat as THREE.MeshStandardMaterial).emissiveIntensity, 0)
  assert.equal(m.parts.get('sensor')!.outline.visible, false)
  // 발광 없는 재료(Lambert는 있음 · Basic은 없음)와 색 없는 재료
  assert.equal(m.parts.get('comm')!.untinted, 1)
  assert.equal(m.parts.get('gripper')!.untinted, 0)
  // 숨긴 메시가 앞에 있어도 그리퍼
  root.updateMatrixWorld(true)
  const ray = new THREE.Raycaster(new THREE.Vector3(0, 0, 0.1), new THREE.Vector3(0, -1, 0))
  assert.equal(pickPart(m, ray), 'gripper')
  // 텍스처까지 해제
  let tex = 0
  ;(shared.map as THREE.Texture).addEventListener('dispose', () => tex++)
  m.dispose()
  assert.equal(tex, 1)
})

check('상태 색 반영: 기본(확인 불가)은 6개 모두 회색, 시험용 상태는 상태별 색', () => {
  const model = buildOhtModel()
  applyAppearance(model, unknownPartStatuses(), null)
  for (const p of model.parts.values()) assert.equal(`#${p.materials[0].color.getHexString()}`, OHT_PART_TONE_STYLE.unknown.color)
  applyAppearance(model, FIXTURE_STATUSES, null)
  for (const id of OHT_PART_IDS) assert.equal(`#${model.parts.get(id)!.materials[0].color.getHexString()}`, OHT_PART_TONE_STYLE[FIXTURE_STATUSES[id]].color, id)
  model.dispose()
})

check('선택 강조: 고른 부품만 발광 + 테두리, 다른 부품으로 바꾸면 옮겨 감, null이면 모두 해제, 상태 색은 그대로', () => {
  const model = buildOhtModel()
  const materials0 = (id: OhtPartId) => model.parts.get(id)!.materials[0]
  const lit = () => OHT_PART_IDS.filter((id) => (materials0(id).emissiveIntensity ?? 0) > 0)
  const outlined = () => OHT_PART_IDS.filter((id) => model.parts.get(id)!.outline.visible)
  applyAppearance(model, unknownPartStatuses(), 'hoist')
  assert.deepEqual(lit(), ['hoist'])
  assert.deepEqual(outlined(), ['hoist'])
  assert.equal(`#${model.parts.get('hoist')!.materials[0].emissive!.getHexString()}`, OHT_SELECTION_COLOR)
  assert.equal(`#${model.parts.get('hoist')!.materials[0].color.getHexString()}`, OHT_PART_TONE_STYLE.unknown.color)
  applyAppearance(model, unknownPartStatuses(), 'sensor')
  assert.deepEqual(lit(), ['sensor'])
  assert.deepEqual(outlined(), ['sensor'])
  applyAppearance(model, unknownPartStatuses(), null)
  assert.deepEqual(lit(), [])
  assert.deepEqual(outlined(), [])
  // 테두리 점은 부품 메시의 모서리(비어 있지 않음)
  for (const p of model.parts.values()) assert.ok(p.outline.geometry.getAttribute('position').count > 0)
  model.dispose()
})

/** 엔진의 처음 구도와 같은 계산(경계 상자 맞춤) */
function cameraAt(aspect: number, dir: THREE.Vector3, dist?: number) {
  const b = schematicBounds()
  const s = boundingSphere(b)
  const center = new THREE.Vector3(...s.center)
  const cam = new THREE.PerspectiveCamera(OHT_FOV_DEG, aspect, 0.01, 100)
  cam.position.copy(center).addScaledVector(dir.clone().normalize(), dist ?? fitBoxDistance(b, [dir.x, dir.y, dir.z], OHT_FOV_DEG, aspect))
  cam.lookAt(center)
  cam.updateMatrixWorld()
  return cam
}

check('고르기: 부품마다 막히지 않고 고를 수 있는 방향이 있음(숨은 부품 없음), 처음 시점에서 6개 모두 부품 가운데를 누르면 그 부품', () => {
  const model = buildOhtModel()
  model.root.updateMatrixWorld(true)
  const ray = new THREE.Raycaster()
  const dirs = [new THREE.Vector3(...OHT_VIEW_DIR), new THREE.Vector3(1, 0, 0), new THREE.Vector3(-1, 0, 0), new THREE.Vector3(0, 0, 1), new THREE.Vector3(0, 0, -1), new THREE.Vector3(0.3, 1, 0.2), new THREE.Vector3(0.2, -1, 0.3)]
  const seenFrom: Record<string, number> = {}
  for (const id of OHT_PART_IDS) {
    const c = partCenter(model, id)!
    let ok = 0
    for (const d of dirs) {
      const cam = cameraAt(1, d)
      ray.setFromCamera(new THREE.Vector2(c.clone().project(cam).x, c.clone().project(cam).y), cam)
      if (pickPart(model, ray) === id) ok++
    }
    seenFrom[id] = ok
    assert.ok(ok > 0, `${id}: 어느 방향에서도 고를 수 없음`)
  }
  // 처음 시점
  const cam0 = cameraAt(1, new THREE.Vector3(...OHT_VIEW_DIR))
  const hitAtStart = OHT_PART_IDS.filter((id) => {
    const p = partCenter(model, id)!.project(cam0)
    ray.setFromCamera(new THREE.Vector2(p.x, p.y), cam0)
    return pickPart(model, ray) === id
  })
  console.log(`   처음 시점에서 가운데를 눌러 그 부품이 골라짐: ${hitAtStart.length}/6 (${hitAtStart.join(', ')}) · 방향별 ${JSON.stringify(seenFrom)}`)
  assert.equal(hitAtStart.length, 6)
  model.dispose()
})

check('고르기: 빈 곳 → null, 참고 레일을 누르면 뒤에 가려진 부품을 고르지 않음(null)', () => {
  const model = buildOhtModel()
  model.root.updateMatrixWorld(true)
  const ray = new THREE.Raycaster()
  const cam = cameraAt(1, new THREE.Vector3(...OHT_VIEW_DIR))
  ray.setFromCamera(new THREE.Vector2(0.95, 0.95), cam)
  assert.equal(pickPart(model, ray), null)
  // 레일 끝(부품 바깥) — 위에서 수직으로
  ray.set(new THREE.Vector3(1.2, 5, 0), new THREE.Vector3(0, -1, 0))
  assert.equal(pickPart(model, ray), null)
  // 레일 가운데 위에서 수직으로: 레일 바로 아래 주행부가 있지만 레일이 먼저 맞으므로 null
  ray.set(new THREE.Vector3(0, 5, 0), new THREE.Vector3(0, -1, 0))
  assert.equal(pickPart(model, ray), null)
  // 레일이 없는 자리 위에서: 주행부
  ray.set(new THREE.Vector3(0, 5, 0.27), new THREE.Vector3(0, -1, 0))
  assert.equal(pickPart(model, ray), 'drive')
  model.dispose()
})

check('처음 구도: 가로 · 세로 비가 달라도(세로로 긴 0.3 ~ 가로로 긴 4) 모델 경계 꼭짓점 8개가 모두 화면 안이면서 화면을 넉넉히 씀, 크기 0 영역은 비 1로', () => {
  const b = schematicBounds()
  const corners = [b.min[0], b.max[0]].flatMap((x) => [b.min[1], b.max[1]].flatMap((y) => [b.min[2], b.max[2]].map((z) => new THREE.Vector3(x, y, z))))
  const used: string[] = []
  for (const aspect of [0.3, 0.5, 0.75, 1, 1.6, 2.5, 4]) {
    const cam = cameraAt(aspect, new THREE.Vector3(...OHT_VIEW_DIR))
    let edge = 0
    for (const c of corners) {
      const p = c.clone().project(cam)
      assert.ok(Math.abs(p.x) <= 1 && Math.abs(p.y) <= 1 && p.z < 1, `aspect ${aspect}: 잘림 ${p.x.toFixed(2)}, ${p.y.toFixed(2)}`)
      edge = Math.max(edge, Math.abs(p.x), Math.abs(p.y))
    }
    // 화면을 넉넉히 쓴다: 가장 바깥 꼭짓점이 가장자리 여백(8%) 바로 안
    assert.ok(edge > 0.85 && edge <= 0.93, `aspect ${aspect}: 가장 바깥 ${edge.toFixed(3)}`)
    used.push(`${aspect}:${edge.toFixed(2)}`)
  }
  console.log(`   비율별 가장 바깥 꼭짓점(화면 반폭 = 1): ${used.join(' ')}`)
  const dir: [number, number, number] = [...OHT_VIEW_DIR]
  for (const aspect of [0.5, 1, 2]) assert.ok(fitBoxDistance(b, dir, OHT_FOV_DEG, aspect) < fitDistance(boundingSphere(b).radius, OHT_FOV_DEG, aspect), '상자 맞춤이 구 맞춤보다 가깝다')
  for (const bad of [0, -1, Number.NaN]) assert.equal(fitBoxDistance(b, dir, OHT_FOV_DEG, bad), fitBoxDistance(b, dir, OHT_FOV_DEG, 1))
  // 바로 위에서 보는 방향도 퇴화하지 않음(구 반지름보다 먼 유한한 거리)
  const top = fitBoxDistance(b, [0, 1, 0], OHT_FOV_DEG, 1)
  assert.ok(Number.isFinite(top) && top > boundingSphere(b).radius, `위에서 ${top}`)
  const r = boundingSphere(b).radius
  assert.ok(fitDistance(r, OHT_FOV_DEG, 0.3) > fitDistance(r, OHT_FOV_DEG, 1))
  assert.equal(fitDistance(r, OHT_FOV_DEG, 2), fitDistance(r, OHT_FOV_DEG, 1)) // 가로로 넓으면 세로가 좁은 쪽 — 같은 거리
  for (const bad of [0, -1, Number.NaN, Infinity]) assert.equal(fitDistance(r, OHT_FOV_DEG, bad), fitDistance(r, OHT_FOV_DEG, 1))
})

check('자원 해제: 모델의 형상 · 재료를 한 번씩 모두 놓음', () => {
  const model = buildOhtModel()
  const geos = new Set<THREE.BufferGeometry>()
  const mats = new Set<THREE.Material>()
  model.root.traverse((o) => {
    const m = o as THREE.Mesh
    if (m.geometry) geos.add(m.geometry)
    if (m.material) mats.add(m.material as THREE.Material)
  })
  let g = 0
  let mt = 0
  geos.forEach((x) => x.addEventListener('dispose', () => g++))
  mats.forEach((x) => x.addEventListener('dispose', () => mt++))
  model.dispose()
  assert.equal(g, geos.size)
  assert.equal(mt, mats.size)
  assert.equal(model.parts.size, 0)
})

check('부품별 로그 이벤트 종류 — 6개 부품 모두, 스키마의 이벤트 안, 중복 없음, 검색 상한(100) 이하', () => {
  assert.deepEqual(Object.keys(OHT_PART_LOG_TYPES), [...OHT_PART_IDS])
  const known = new Set(Object.keys(logDataSchemas))
  assert.ok(known.size > 0)
  for (const id of OHT_PART_IDS) {
    const types = OHT_PART_LOG_TYPES[id]
    assert.ok(types.length > 0, id)
    assert.ok(types.length <= 100, id)
    assert.equal(new Set(types).size, types.length, id)
    for (const t of types) assert.ok(known.has(t), `${id}: ${t}`)
  }
})

check('부품별 로그 — 축 이름으로만 갈리는 이벤트는 넣지 않음, 고른 부품 없으면 조건 없음, 돌려준 배열은 사본', () => {
  const all = new Set<string>(OHT_PART_IDS.flatMap((id) => OHT_PART_LOG_TYPES[id]))
  for (const t of ['MOT/MOTOR_POWER', 'MOT/CLAMP', 'MOT/NUDGE', 'MOT/AXIS_HALT', 'MOT/TUNE', 'ALM/DRIVER_FAULT']) assert.ok(!all.has(t), t)
  assert.equal(partLogTypes(null), undefined)
  const a = partLogTypes('gripper')!
  assert.deepEqual(a, [...OHT_PART_LOG_TYPES.gripper])
  a.push('DEV/LOOP_STATS')
  assert.ok(!OHT_PART_LOG_TYPES.gripper.includes('DEV/LOOP_STATS'))
})

console.log(`\n${passed}개 통과`)
