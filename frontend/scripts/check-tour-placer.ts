// DSH-531 3D 견학 모드 차량 그릴 자세 검사(vehiclePlacer.ts, 지어낸 map3d · 차량 ID). 실행: npm run test:map
// 1) 계산 자리 그대로(부드럽게 · 따라잡기 없음 — 큰 점프도 그 자리, 곡선도 레일 위) 2) 그린 속도 = 계산 속도
// 3) 앞차 간격: 뒤차를 뒤로 밀지 않음 · 계산 자리를 넘지 않음 4) 정거장 포트 자리: 지난 차를 되돌리지 않음 · 서 있다 출발해도 튀지 않음
// 5) 노드 위 방향 6) 오래 건너뛴 뒤(안개 밖 · 창 전환) 다시 구하면 계산 자리에 바로
import assert from 'node:assert/strict'

import type { MapPlace, MotionState, VehiclePosition } from '../src/map/position/model.ts'
import { indexMap3d, parseMap3d, poseOf, type Map3d, type Pose3 } from '../src/map/tour/map3d.ts'
import { MIN_GAP_MM, VehiclePlacer, type StationSpot } from '../src/map/tour/vehiclePlacer.ts'

let passed = 0
function check(name: string, fn: () => void) {
  fn()
  passed++
  console.log(`ok - ${name}`)
}
const close = (a: number, b: number, eps = 1e-9) => Math.abs(a - b) <= eps

const map: Map3d = {
  schemaVersion: 1,
  kind: 'map3d',
  unit: 'mm',
  bounds: { minX: 0, minY: 0, maxX: 20000, maxY: 10000 },
  assumptions: [],
  nodes: [
    { id: 1, x: 0, y: 0, z: 3600 },
    { id: 2, x: 10000, y: 0, z: 3600 },
    { id: 3, x: 10000, y: 10000, z: 3600 },
    { id: 4, x: 20000, y: 0, z: 3600 },
  ],
  links: [
    { id: 11, from: 1, to: 2, length: 10000, curve: false, z: [3600, 3600] },
    // 분기 곡선(꺾인 점)
    { id: 12, from: 2, to: 3, length: 12000, curve: true, z: [3600, 3600], points: [[10000, 0, 3600], [14000, 5000, 3600], [10000, 10000, 3600]] },
    { id: 13, from: 2, to: 4, length: 10000, curve: false, z: [3600, 3600] },
  ],
  equipment: [],
  ports: [],
  stations: [],
}
const idx = indexMap3d(parseMap3d(map))
/** 정거장: 노드 2, 차가 서는 포트 자리 = 링크 11 의 6 m */
const SPOT: StationSpot = { link: 11, offset: 6000 }
const spots = new Map<number, StationSpot>([[2, SPOT]])

function veh(id: string, place: MapPlace, state: MotionState = 'moving', headingLink?: number): VehiclePosition {
  return { vehicleId: id, kind: 'estimated', place, at: 0, observedAt: 0, state, headingLink }
}
const pose = (): Pose3 => ({ x: 0, y: 0, z: 0, dx: 1, dy: 0, dz: 0 })
/** 시험 시계(ms): 갱신마다 STEP 씩. 워커 시계는 이 시계와 원점이 다르다(−5,000 ms) */
const clock = new WeakMap<VehiclePlacer, number>()
const STEP = 150
/**
 * 한 번 갱신(새 워커 프레임): beginFrame · prepare 후 차량마다 place. 돌려주는 자세 = 다음 갱신 직전(구간 끝까지 간 뒤) 그린 자세(차량 순서).
 * 계산 자리 규칙(간격 · 포트 자리 · 그대로) 시험용
 */
function update(pl: VehiclePlacer, list: VehiclePosition[]): Pose3[] {
  const t = (clock.get(pl) ?? 0) + STEP
  clock.set(pl, t)
  assert.ok(pl.beginFrame(t, t - 5000))
  pl.prepare(list)
  const slots = list.map((p) => {
    const s = pl.place(p, t)
    assert.ok(s, `${p.vehicleId} 자리 없음`)
    pl.poseAt(s, t, pose())
    return s
  })
  return slots.map((s) => ({ ...pl.poseAt(s, t + STEP - 1, pose()) }))
}
function samePose(a: Pose3, b: Pose3, msg: string) {
  assert.ok(close(a.x, b.x) && close(a.y, b.y) && close(a.z, b.z), `${msg}: 자리 (${a.x}, ${a.y}, ${a.z}) ≠ (${b.x}, ${b.y}, ${b.z})`)
  assert.ok(close(a.dx, b.dx) && close(a.dy, b.dy) && close(a.dz, b.dz), `${msg}: 방향`)
}
/** 그린 자리 offset(링크 11 · 직선, 장면 x → mm) */
const off11 = (p: Pose3) => (p.x + 10) * 1000

check('계산 자리 그대로: 곡선 · 분기 위 · 20 m 점프도 그 자리(직선으로 따라가지 않음)', () => {
  const pl = new VehiclePlacer(idx, spots)
  const seq: [MapPlace, number?][] = [
    [{ link: 11, offset: 1000 }],
    [{ link: 11, offset: 1150 }],
    [{ link: 12, offset: 6000 }], // 곡선 중간으로 큰 점프(직선 거리 약 6.6 m)
    [{ link: 12, offset: 6100 }],
    [{ link: 13, offset: 9000 }], // 다른 분기로 20 m 넘게
    [{ node: 4 }, 13],
  ]
  for (const [place, heading] of seq) {
    const [got] = update(pl, [veh('V-1', place, 'moving', heading ?? ('link' in place ? place.link : undefined))])
    samePose(got, poseOf(idx, place, undefined, heading ?? ('link' in place ? place.link : undefined))!, JSON.stringify(place))
  }
})

check('그린 속도 = 계산 속도(곡선 포함, 매 갱신 이동 거리 비 1.000)', () => {
  const pl = new VehiclePlacer(idx, spots)
  // 링크 11 → 12(곡선) 를 30 Hz 로 2.4~5 m/s 사이 바뀌는 속도로 간다
  let s = 0
  let maxRatio = 0
  let prev: Pose3 | null = null
  let prevComp: Pose3 | null = null
  for (let k = 0; k < 400 && s < 21000; k++) {
    s += (2400 + 2600 * Math.abs(Math.sin(k / 7))) / 30
    const place: MapPlace = s < 10000 ? { link: 11, offset: s } : { link: 12, offset: s - 10000 }
    const [got] = update(pl, [veh('V-2', place, 'moving', 'link' in place ? place.link : undefined)])
    const comp = poseOf(idx, place)!
    if (prev && prevComp) {
      const drawnStep = Math.hypot(got.x - prev.x, got.y - prev.y, got.z - prev.z)
      const compStep = Math.hypot(comp.x - prevComp.x, comp.y - prevComp.y, comp.z - prevComp.z)
      if (compStep > 0) maxRatio = Math.max(maxRatio, drawnStep / compStep)
    }
    prev = got
    prevComp = comp
  }
  console.log(`  그린 이동 / 계산 이동 최대 ${maxRatio.toFixed(6)}`)
  assert.ok(maxRatio <= 1 + 1e-9, `그린 속도가 계산보다 빠름 ${maxRatio}`)
})

check('앞차 간격: 가까우면 앞차 − 1.2 m, 앞차가 뒤로 튀어도 뒤차를 뒤로 밀지 않음(지난번 자리) · 계산 자리를 넘지 않음', () => {
  const pl = new VehiclePlacer(idx, spots)
  // 간격 넉넉: 그대로
  let [a, b] = update(pl, [veh('L', { link: 11, offset: 8000 }), veh('F', { link: 11, offset: 5000 })])
  assert.ok(close(off11(a), 8000, 1e-6) && close(off11(b), 5000, 1e-6))
  // 앞차가 6 m 로 뒤로 튐: 뒤차 계산 5.2 m — 간격 자리 4.8 m 는 지난번 5 m 보다 뒤 → 5 m 에 둔다
  ;[a, b] = update(pl, [veh('L', { link: 11, offset: 6000 }), veh('F', { link: 11, offset: 5200 })])
  assert.ok(close(off11(b), 5000, 1e-6), `뒤로 밀림 ${off11(b)}`)
  // 앞차가 다시 앞으로: 간격 자리(7.5 − 1.2 = 6.3 m)가 계산 자리(5.4 m)보다 앞 → 계산 자리
  ;[a, b] = update(pl, [veh('L', { link: 11, offset: 7500 }), veh('F', { link: 11, offset: 5400 })])
  assert.ok(close(off11(b), 5400, 1e-6))
  // 뒤차가 앞차에 바짝: 간격 자리 6.3 m(지난번 5.4 m 보다 앞) — 계산 자리 7 m 보다 뒤
  ;[a, b] = update(pl, [veh('L', { link: 11, offset: 7500 }), veh('F', { link: 11, offset: 7000 })])
  assert.ok(close(off11(b), 6300, 1e-6))
  // 무수신 뒤차는 옮기지 않는다
  ;[, b] = update(pl, [veh('L', { link: 11, offset: 7500 }), veh('X', { link: 11, offset: 7300 }, 'offline')])
  assert.ok(close(off11(b), 7300, 1e-6))
  void a
})

check('앞차 간격(무작위 3대 · 2,000번): 계산이 앞으로만 가면 그린 자리도 뒤로 가지 않고 계산 자리를 넘지 않음', () => {
  const pl = new VehiclePlacer(idx, spots)
  let seed = 7
  const rnd = () => ((seed = (seed * 1103515245 + 12345) % 2147483648) / 2147483648)
  const comp = [3000, 1500, 0]
  const lastDrawn = [-Infinity, -Infinity, -Infinity]
  let holds = 0
  for (let k = 0; k < 2000; k++) {
    // 뒤 두 대는 앞으로만, 맨 앞은 가끔 뒤로 튐(계산기의 예측 바로잡기 흉내)
    comp[0] = Math.min(10000, Math.max(comp[1], comp[0] + (rnd() < 0.15 ? -1500 * rnd() : 400 * rnd())))
    comp[1] = Math.min(comp[0], comp[1] + 400 * rnd())
    comp[2] = Math.min(comp[1], comp[2] + 400 * rnd())
    if (comp[2] >= 9000) {
      comp.splice(0, 3, 3000, 1500, 0)
      lastDrawn.fill(-Infinity)
      update(pl, ['A', 'B', 'C'].map((id) => veh(id, { node: 1 })))
      continue
    }
    const got = update(pl, ['A', 'B', 'C'].map((id, i) => veh(id, { link: 11, offset: comp[i] })))
    for (let i = 1; i < 3; i++) {
      const d = off11(got[i])
      assert.ok(d <= comp[i] + 1e-6, `계산 자리를 넘음 ${d} > ${comp[i]}`)
      assert.ok(d >= lastDrawn[i] - 1e-6, `뒤로 감 ${lastDrawn[i]} → ${d}`)
      if (d < comp[i] - 1e-6 && close(d, lastDrawn[i], 1e-6)) holds++
      lastDrawn[i] = d
    }
  }
  console.log(`  지난번 자리에 둔 횟수 ${holds}`)
  assert.ok(holds > 0, '시험이 붙잡는 경우를 지나지 않음')
})

check('정거장: 노드에 서 있다고 계산되면 포트 자리 · 포트 자리에 섰다 출발해도 튀지 않음', () => {
  const pl = new VehiclePlacer(idx, spots)
  update(pl, [veh('S', { link: 11, offset: 5800 }, 'moving', 11)])
  // 도착 로그 → 노드 2 에 섬: 포트 자리(링크 11 · 6 m)에 그림
  let [g] = update(pl, [veh('S', { node: 2 }, 'stopped')])
  samePose(g, poseOf(idx, SPOT, undefined, SPOT.link)!, '포트 자리')
  // 발생기가 서 있는 동안 실제 자리(링크 중간)를 보냄: 같은 자리
  ;[g] = update(pl, [veh('S', { link: 11, offset: 6000 }, 'stopped', 11)])
  assert.ok(close(off11(g), 6000, 1e-6))
  ;[g] = update(pl, [veh('S', { node: 2 }, 'stopped')])
  assert.ok(close(off11(g), 6000, 1e-6))
  // 출발: 포트 자리에서 조금 앞 — 튀지 않음
  ;[g] = update(pl, [veh('S', { link: 11, offset: 6150 }, 'moving', 11)])
  assert.ok(close(off11(g), 6150, 1e-6))
})

check('정거장: 이미 포트 자리를 지나 그린 차(같은 링크 앞 · 그 노드 · 나가는 링크)는 포트 자리로 되돌리지 않음', () => {
  const pl = new VehiclePlacer(idx, spots)
  update(pl, [veh('P', { link: 11, offset: 9500 }, 'moving', 11)])
  let [g] = update(pl, [veh('P', { node: 2 }, 'stopped')])
  samePose(g, poseOf(idx, { node: 2 }, undefined, 11)!, '링크 11 의 9.5 m 를 그린 뒤')
  const pl2 = new VehiclePlacer(idx, spots)
  update(pl2, [veh('Q', { link: 13, offset: 300 }, 'moving', 13)])
  ;[g] = update(pl2, [veh('Q', { node: 2 }, 'stopped')])
  assert.ok(close(g.x, poseOf(idx, { node: 2 })!.x), '나가는 링크에서 노드로 — 포트 자리 아님')
  // 그 노드에 이미 그렸으면(지나는 중 멈춤) 노드에 둔다
  ;[g] = update(pl2, [veh('Q', { node: 2 }, 'stopped')])
  assert.ok(close(g.x, poseOf(idx, { node: 2 })!.x))
  // 처음 보는 차(그린 적 없음)는 포트 자리
  const pl3 = new VehiclePlacer(idx, spots)
  ;[g] = update(pl3, [veh('R', { node: 2 }, 'stopped')])
  assert.ok(close(off11(g), 6000, 1e-6))
})

check('노드 위 방향: 진행 링크를 모르면 지난번 그린 방향, 처음이면 나가는 링크 방향', () => {
  const pl = new VehiclePlacer(idx, new Map())
  let [g] = update(pl, [veh('N', { node: 2 })])
  const out = poseOf(idx, { node: 2 }, undefined, 12)!
  assert.ok(close(g.dx, out.dx) && close(g.dz, out.dz), '처음 = 나가는 링크(12) 방향')
  update(pl, [veh('N', { link: 11, offset: 9900 }, 'moving', 11)])
  ;[g] = update(pl, [veh('N', { node: 2 })])
  assert.ok(close(g.dx, 1) && close(g.dz, 0), '지난번(링크 11, +X) 방향')
})

check('오래 건너뛴 뒤(안개 밖 · 창 전환) 다시 구하면 계산 자리에 바로(따라가는 중간 자리 없음)', () => {
  const pl = new VehiclePlacer(idx, spots)
  update(pl, [veh('F', { link: 11, offset: 500 }, 'moving', 11)])
  // 그사이 갱신 없음 — 다음 갱신은 다른 링크 끝 가까이
  const [g] = update(pl, [veh('F', { link: 13, offset: 8000 }, 'moving', 13)])
  samePose(g, poseOf(idx, { link: 13, offset: 8000 }, undefined, 13)!, '다시 구한 자리')
  assert.equal(pl.slot('F')!.link, 13)
  assert.equal(MIN_GAP_MM, 1200)
})

// ---- 프레임 사이 레일 보간: 워커 30Hz → 화면 120Hz 결정적 모의 ----
/** 링크 11 → 13(둘 다 +X 직선, 노드 2 에서 이어짐)의 선형 자리(mm) */
const linOf = (pl: MapPlace) => ('node' in pl ? (pl.node === 2 ? 10000 : pl.node === 4 ? 20000 : 0) : pl.link === 11 ? pl.offset : 10000 + pl.offset)
const placeOf = (s: number): MapPlace => (s < 10000 ? { link: 11, offset: s } : { link: 13, offset: Math.min(10000, s - 10000) })
const drawnLin = (p: Pose3) => (p.x + 10) * 1000

interface SimOut {
  /** 화면 프레임마다 그린 자리 이동 / (계산 속도 × 프레임 시간) — 움직이는 구간만 */
  ratios: number[]
  /** 그린 자리가 뒤로 간 최대(mm) · 받은 계산 자리를 넘은 최대(mm) */
  back: number
  over: number
  /** 마지막 그린 자리(mm) */
  last: number
}
/**
 * truth(초) → 선형 자리(mm). 워커는 T 마다(± jitter ms) 계산 자리를 만들고, 화면은 renderHz 로 돌며 1 ms 뒤 첫 화면 프레임에 받는다
 * (TourPage 와 같이 그사이 여러 프레임이 오면 마지막 것만). mode latest = 받은 계산 자리에 바로(예전), interp = vehiclePlacer
 */
function simulate(truth: (t: number) => number, speedAt: (t: number) => number, endS: number, mode: 'latest' | 'interp', renderHz = 120, jitterMs = 0, workerHz = 30, state: (t: number) => MotionState = () => 'moving'): SimOut {
  let seed = 11
  const rnd = () => ((seed = (seed * 1103515245 + 12345) % 2147483648) / 2147483648)
  const T = 1000 / workerHz
  const frames: { at: number; s: number; t: number }[] = []
  for (let k = 1; k * T <= endS * 1000; k++) {
    const at = k * T + (rnd() * 2 - 1) * jitterMs
    frames.push({ at, s: truth(at / 1000), t: at })
  }
  const pl = new VehiclePlacer(idx, new Map())
  const R = 1000 / renderHz
  let next = 0
  let latest = -1
  let slot: ReturnType<VehiclePlacer['place']> = null
  let prev = NaN
  let prevNow = NaN
  const out: SimOut = { ratios: [], back: 0, over: 0, last: NaN }
  const o = pose()
  for (let j = 1; j * R <= endS * 1000 + 300; j++) {
    const now = j * R
    while (next < frames.length && frames[next].at + 1 <= now) latest = next++
    if (latest < 0) continue
    const f = frames[latest]
    let d: number
    if (mode === 'latest') d = f.s
    else {
      const p = veh('V', placeOf(f.s), state(f.t / 1000), 13)
      if (pl.beginFrame(now, f.at - 5000)) {
        pl.prepare([p])
        slot = pl.place(p, now)
      }
      d = drawnLin(pl.poseAt(slot!, now, o))
    }
    if (!Number.isNaN(prev)) {
      out.back = Math.max(out.back, prev - d)
      const v = speedAt((now - 60) / 1000)
      if (v > 0 && now > 300 && now < endS * 1000 - 100) out.ratios.push((d - prev) / ((v * (now - prevNow)) / 1000))
    }
    out.over = Math.max(out.over, d - f.s)
    prev = d
    prevNow = now
  }
  out.last = prev
  return out
}
const V = 8000
const cruise = (t: number) => 500 + V * t
const fmtR = (r: number[]) => `최소 ${Math.min(...r).toFixed(3)} · 최대 ${Math.max(...r).toFixed(3)} · 멈춘 프레임 ${r.filter((x) => x < 0.01).length}/${r.length}`

check('30Hz 계산 자리 → 120Hz 화면: 프레임마다 그린 이동이 계산 속도 ±10% 안(예전: 3프레임 멈춤 + 4배 이동), 링크 11 → 13 넘어감 포함', () => {
  for (const jitter of [0, 2, 4]) {
    const before = simulate(cruise, () => V, 2.2, 'latest', 120, jitter)
    const after = simulate(cruise, () => V, 2.2, 'interp', 120, jitter)
    console.log(`  워커 흔들림 ±${jitter} ms — 예전(받은 자리 그대로): ${fmtR(before.ratios)} / 보간: ${fmtR(after.ratios)}`)
    for (const r of after.ratios) assert.ok(r >= 0.9 && r <= 1.1, `흔들림 ±${jitter}: 비 ${r}`)
    assert.ok(after.back <= 1e-6, `뒤로 ${after.back}`)
    assert.ok(after.over <= 1e-6, `계산 자리를 넘음 ${after.over}`)
  }
  const at60 = simulate(cruise, () => V, 2.2, 'interp', 60, 2)
  console.log(`  60Hz 화면 · 흔들림 ±2 ms — 보간: ${fmtR(at60.ratios)}`)
  for (const r of at60.ratios) assert.ok(r >= 0.9 && r <= 1.1)
})

check('멈춤: 계산 자리가 서면 그린 자리도 그 자리에서 그대로(뒤로 · 앞으로 움직이지 않음)', () => {
  const stopAt = 1.0
  const truth = (t: number) => (t < stopAt ? cruise(t) : cruise(stopAt))
  const r = simulate(truth, (t) => (t < stopAt ? V : 0), 2.0, 'interp', 120, 2, 30, (t) => (t < stopAt ? 'moving' : 'stopped'))
  assert.ok(close(r.last, cruise(stopAt), 1e-6), `선 자리 ${r.last}`)
  assert.ok(r.back <= 1e-6 && r.over <= 1e-6)
  // 서 있는 두 프레임 사이는 정확히 그대로
  const pl = new VehiclePlacer(idx, new Map())
  const o = pose()
  let s0 = NaN
  for (let k = 1; k <= 6; k++) {
    const now = k * 33.3
    pl.beginFrame(now, now)
    const p = veh('S', { link: 11, offset: 4321 }, 'stopped', 11)
    pl.prepare([p])
    const s = pl.place(p, now)!
    for (const dt of [0, 8, 16, 25]) {
      const x = drawnLin(pl.poseAt(s, now + dt, o))
      if (!Number.isNaN(s0)) assert.equal(x, s0)
      s0 = x
    }
  }
})

check('뒤로 간 계산 자리: 같은 링크 2 m 안이면 그린 자리에 둠(뒤로 안 감), 다시 앞으로 가면 이어감 · 크게 뒤로(다시 잡기)면 새 자리에 바로', () => {
  const pl = new VehiclePlacer(idx, new Map())
  const o = pose()
  const seq = [6000, 6300, 6600, 6200, 6500, 6900, 7200]
  let prev = -Infinity
  let now = 0
  for (const off of seq) {
    now += 33.3
    pl.beginFrame(now, now)
    const p = veh('B', { link: 11, offset: off }, 'moving', 11)
    pl.prepare([p])
    const s = pl.place(p, now)!
    for (const dt of [0, 8.3, 16.7, 25]) {
      const x = drawnLin(pl.poseAt(s, now + dt, o))
      assert.ok(x >= prev - 1e-6, `뒤로 ${prev} → ${x} (계산 ${off})`)
      prev = x
    }
  }
  assert.ok(close(drawnLin(pl.poseAt(pl.slot('B')!, now + 200, o)), 7200, 1e-6))
  now += 33.3
  pl.beginFrame(now, now)
  const back = veh('B', { link: 11, offset: 1000 }, 'moving', 11)
  pl.prepare([back])
  const s = pl.place(back, now)!
  assert.ok(close(drawnLin(pl.poseAt(s, now, o)), 1000, 1e-6), '6 m 넘게 뒤로 — 새 자리에 바로')
})

check('링크 → 노드 → 다음 링크: 레일 위로 이어 앞으로만, 받은 계산 자리를 넘지 않음', () => {
  const pl = new VehiclePlacer(idx, new Map())
  const o = pose()
  const seq: MapPlace[] = [{ link: 11, offset: 9500 }, { link: 11, offset: 9800 }, { node: 2 }, { link: 13, offset: 250 }, { link: 13, offset: 520 }]
  let prev = -Infinity
  let now = 0
  for (const place of seq) {
    now += 33.3
    pl.beginFrame(now, now)
    const p = veh('N', place, 'moving', 'link' in place ? place.link : 13)
    pl.prepare([p])
    const s = pl.place(p, now)!
    for (const dt of [0, 8.3, 16.7, 25]) {
      const x = drawnLin(pl.poseAt(s, now + dt, o))
      assert.ok(x >= prev - 1e-6 && x <= linOf(place) + 1e-6, `${JSON.stringify(place)}: ${prev} → ${x}`)
      assert.ok(prev === -Infinity || x - prev <= 400, `튐 ${x - prev}`)
      prev = x
    }
  }
})

check('프레임을 건너뛴 차(안개 밖) · 창 전환으로 오래 멈춘 뒤: 계산 자리에 바로(미끄러지지 않음)', () => {
  const pl = new VehiclePlacer(idx, new Map())
  const o = pose()
  const at = (now: number, off: number, include: boolean) => {
    pl.beginFrame(now, now)
    const p = veh('F', { link: 11, offset: off }, 'moving', 11)
    pl.prepare(include ? [p] : [])
    return include ? pl.place(p, now)! : null
  }
  at(33, 1000, true)
  for (let k = 2; k <= 6; k++) at(33 * k, 0, false)
  let s = at(33 * 7, 3000, true)!
  assert.ok(close(drawnLin(pl.poseAt(s, 33 * 7, o)), 3000, 1e-6), '건너뛴 뒤')
  at(33 * 8, 3200, true)
  s = at(33 * 8 + 2000, 6000, true)!
  assert.ok(close(drawnLin(pl.poseAt(s, 33 * 8 + 2000, o)), 6000, 1e-6), '창 전환 뒤')
})

console.log(`\n${passed}개 통과`)
