// DSH-531 실시간 위치가 뒤로 가거나 튀지 않는지(position/live.ts · liveFeed.ts) 검사 — 지어낸 직선 레일 · 지어낸 주행. 실행: npm run test:map
// 표시 지연(fixed · auto)이면 보여 주는 시각 T 직후 관측이 대기열에 있으므로 앞뒤 관측 사이 보간(Hermite, 단조) — 브레이크 · 허가 대기 · 빠른 차량 ·
// 정거장 출발(링크 중간) · 관측 간격 0.2 / 1 / 2초에서 뒤로 가지 않고, 정지점을 넘지 않고, 그린 속도가 기록 속도와 맞는다.
// 표시 지연이 꺼져 있으면(off) 예전처럼 밀어서 추정하되 마지막으로 낸 자리보다 뒤로 가지 않는다.
import assert from 'node:assert/strict'

import { LIVE_MAX_SPEED_MM_S, LiveTracker, type LivePosition } from '../src/map/position/live.ts'
import type { LiveSnapshot, LiveStreamMessage, LiveWireEvent } from '../src/map/position/liveContract.ts'
import { LiveFeed, type LiveClock, type LiveTransport } from '../src/map/position/liveFeed.ts'
import type { MapPlace } from '../src/map/position/model.ts'
import type { PositionEvent, PositionEventBody } from '../src/map/position/normalize.ts'
import { indexRailMap, type RailMapIndex } from '../src/map/railMapIndex.ts'
import { parseRailMap } from '../src/map/validate.ts'

let passed = 0
async function check(name: string, fn: () => Promise<void> | void) {
  await fn()
  passed++
  console.log(`ok - ${name}`)
}

const T0 = Date.UTC(2030, 0, 1)

/** 직선 레일: 노드 i+1이 x = xs[i], 링크 100+i+1 = (i+1 → i+2). extra: 덧붙일 노드 [id, x, y] · 링크 [id, from, to] */
function chain(xs: number[], extraNodes: [number, number, number][] = [], extraLinks: [number, number, number][] = []) {
  const nodes: [number, number, number][] = xs.map((x, i) => [i + 1, x, 0])
  nodes.push(...extraNodes)
  const links: [number, number, number][] = []
  for (let i = 0; i + 1 < xs.length; i++) links.push([100 + i + 1, i + 1, i + 2])
  links.push(...extraLinks)
  const pos = new Map(nodes.map(([id, x, y]) => [id, { x, y }]))
  const maxX = Math.max(...nodes.map((n) => n[1]))
  const index = indexRailMap(
    parseRailMap({
      schemaVersion: 1,
      unit: 'mm',
      source: { format: 'test', converter: 'test@1', fileName: 't.xlsx', fileBytes: 1, modifiedAt: '2030-01-01T00:00:00Z', sha256: '0', loadedAt: '2030-01-01T00:00:00Z' },
      bounds: { minX: 0, minY: -10000, maxX, maxY: 10000 },
      idRules: { node: 'test', link: 'test' },
      nodes: nodes.map(([id, x, y]) => ({ id, name: `n${id}`, x, y, zcu: null, zcuRole: 'none' })),
      links: links.map(([id, from, to]) => {
        const a = pos.get(from)!
        const b = pos.get(to)!
        return { id, name: `l${id}`, from, to, bay: 'B', length: Math.max(1, Math.round(Math.hypot(b.x - a.x, b.y - a.y))), curve: false }
      }),
      bays: [{ id: 'B', kind: 'intrabay', neighbors: [], bounds: { minX: 0, minY: -10000, maxX, maxY: 10000 } }],
      equipment: [],
      ports: [],
      zcus: [],
      vehicleTypes: [],
      assumptions: [],
      warnings: [],
    }),
  )
  /** 직선 위 좌표(mm) */
  const lin = (p: MapPlace): number => ('node' in p ? xs[p.node - 1] : xs[index.linkById.get(p.link)!.from - 1] + p.offset)
  /** 좌표 s의 상태 송신 값(현재 노드 · 다음 노드 · 남은 거리) */
  const at = (s: number) => {
    let i = 0
    while (i + 1 < xs.length - 1 && s >= xs[i + 1]) i++
    return { cur: i + 1, next: i + 2, remain: Math.round(xs[i + 1] - s) }
  }
  return { index, lin, at, xs }
}

/** 구간별 등가속 주행. segs: [시간(s), 가속도(mm/s²)] → s(t) · v(t) (t초) */
function profile(v0: number, segs: [number, number][]) {
  const pts: { t: number; s: number; v: number; a: number }[] = []
  let t = 0
  let s = 0
  let v = v0
  for (const [d, a] of segs) {
    pts.push({ t, s, v, a })
    s += v * d + 0.5 * a * d * d
    v += a * d
    t += d
  }
  pts.push({ t, s, v, a: 0 })
  return (tt: number) => {
    let k = pts.length - 1
    while (k > 0 && pts[k].t > tt) k--
    const p = pts[k]
    const dt = tt - p.t
    const a = k === pts.length - 1 ? 0 : p.a
    return { s: p.s + p.v * dt + 0.5 * a * dt * dt, v: Math.max(0, p.v + a * dt) }
  }
}

/** 기준 시각 tS(s)에 처음 x를 지나는 시각(이분 탐색) */
function crossing(f: (t: number) => { s: number }, x: number, lo: number, hi: number): number | null {
  if (f(hi).s < x) return null
  for (let n = 0; n < 60; n++) {
    const mid = (lo + hi) / 2
    if (f(mid).s >= x) hi = mid
    else lo = mid
  }
  return hi
}

class Events {
  readonly list: PositionEvent[] = []
  private seq = 0
  push(tS: number, body: PositionEventBody) {
    this.list.push({ ...body, v: 'A', t: Math.round(T0 + tS * 1000), src: 'SIDEA', seq: ++this.seq } as PositionEvent)
  }
  sorted() {
    return [...this.list].sort((a, b) => a.t - b.t || a.seq - b.seq)
  }
}

function toWire(e: PositionEvent, seq: number): LiveWireEvent {
  const base = { eventId: `${e.v}|${seq}`, deviceId: e.v, seq, eventTime: e.t, source: 'SIDEA' }
  switch (e.k) {
    case 'status':
      return { ...base, kind: 'status', curNode: e.cur, nextNode: e.next, remainMm: e.remain, speedMmS: e.vel, destNode: e.dest }
    case 'through':
      return { ...base, kind: 'through', linkId: e.link, fromNode: e.from, toNode: e.to }
    case 'arrival':
      return { ...base, kind: 'arrival', node: e.node }
    case 'pass-wait':
      return { ...base, kind: 'pass-wait', linkId: e.link, node: e.node, by: e.by, holder: e.holder, zcu: e.zcu }
    case 'pass-ok':
      return { ...base, kind: 'pass-ok', linkId: e.link, node: e.node, waitMs: e.waitMs }
    default:
      throw new Error(`toWire: ${e.k}`)
  }
}

class Clock implements LiveClock {
  t = 0
  now() {
    return this.t
  }
  setTimeout() {
    return 0 // 하트비트 · 재연결은 이 검사 대상이 아님
  }
  clearTimeout() {}
}

const flush = () => new Promise<void>((r) => setImmediate(r))

type Display = { mode: 'off' } | { mode: 'fixed'; fixedMs: number } | { mode: 'auto'; minMs: number }

interface Sample {
  /** 보여 주는 시각(s, T0 기준) */
  disp: number
  pos: LivePosition
}

/**
 * 이벤트를 지연(발생 → 수신)을 두고 흘리며 30 Hz로 위치를 묻는다. off면 계산기에 바로, 아니면 LiveFeed(표시 지연)로.
 * 첫 이벤트는 Snapshot으로 준다.
 */
async function simulate(index: RailMapIndex, events: PositionEvent[], display: Display, endS: number, lagMs: number): Promise<Sample[]> {
  const clock = new Clock()
  const jitter = (k: number) => (display.mode === 'off' ? 0 : ((k * 7919) % 400) - 200)
  let prev = -Infinity
  const arrivals = events.map((e, k) => (prev = Math.max(prev, e.t + lagMs + jitter(k))))
  const [first, ...rest] = events
  clock.t = first.t + lagMs
  let tracker: LiveTracker
  let feed: LiveFeed | null = null
  let send: ((e: LiveWireEvent[]) => void) | null = null
  if (display.mode === 'off') {
    tracker = new LiveTracker(index)
    tracker.ingest(first)
  } else {
    let handlers: { message(m: LiveStreamMessage): void } | null = null
    let streamSeq = 0
    const transport: LiveTransport = {
      open: (h) => ((handlers = h), { close() {} }),
      snapshot: (): Promise<LiveSnapshot> =>
        Promise.resolve({ type: 'snapshot', streamId: 's', streamSeq: 0, serverTime: clock.now(), vehicles: [{ deviceId: 'A', seq: 0, lastEventTime: first.t, events: [toWire(first, 0)] }] }),
    }
    const f = new LiveFeed(index, transport, { clock, display })
    f.start()
    await flush()
    send = (evs) => handlers!.message({ type: 'delta', streamId: 's', streamSeq: ++streamSeq, serverTime: clock.now(), events: evs })
    feed = f
    tracker = f.tracker
  }
  const out: Sample[] = []
  let k = 0
  let seq = 0
  for (let w = clock.t; w <= T0 + endS * 1000; w += 1000 / 30) {
    clock.t = w
    while (k < rest.length && arrivals[k + 1] <= w) {
      const e = rest[k++]
      if (send) send([toWire(e, ++seq)])
      else tracker.ingest(e)
    }
    const p = (feed ? feed.positionsAt(w) : tracker.positionsAt(w))[0]
    if (p) out.push({ disp: ((feed ? feed.displayedAt : w) - T0) / 1000, pos: p })
  }
  feed?.stop()
  return out
}

/** 연속 표본 사이 가장 큰 뒤 걸음(mm)과 가장 빠른 겉보기 속도(mm/s, 보여 주는 시각 기준) */
function motion(samples: Sample[], coord: (p: LivePosition) => number, from = -Infinity, to = Infinity) {
  let back = 0
  let vMax = 0
  for (let i = 1; i < samples.length; i++) {
    const a = samples[i - 1]
    const b = samples[i]
    if (a.disp < from || b.disp > to) continue
    const d = coord(b.pos) - coord(a.pos)
    if (-d > back) back = -d
    const dt = b.disp - a.disp
    if (dt > 0.02) vMax = Math.max(vMax, Math.abs(d) / dt)
  }
  return { back, vMax }
}

// 표시 지연은 관측 간격 + 최대 수신 지연(1.7초)을 덮게 — 그래야 보여 주는 시각 직후 관측이 늘 와 있다
const DISPLAYS = (gapS: number): Display[] => [{ mode: 'fixed', fixedMs: Math.round(gapS * 1000) + 2000 }, { mode: 'auto', minMs: Math.round(gapS * 1000) + 2000 }, { mode: 'off' }]
const label = (d: Display) => (d.mode === 'fixed' ? `fixed ${d.fixedMs}` : d.mode === 'auto' ? `auto ≥${d.minMs}` : 'off')

// ---------------------------------------------------------------- 시나리오: 합류 노드 1 m 앞 정지(브레이크) · 허가 대기
const MERGE_XS = [0, 5000, 10000, 15000, 20000, 25000, 30000, 90000]
const merge = chain(MERGE_XS, [[9, 12000, 3000]], [[200, 9, 4]]) // 노드 4는 합류
function brakeScenario(gapS: number, wait: boolean) {
  const V = 5000
  const DEC = 3000
  const ACC = 2000
  const STOP_AT = 14000 // 노드 4(15 m) 1 m 앞
  const tDec = (STOP_AT - (V * V) / (2 * DEC)) / V
  const tStop = tDec + V / DEC
  const WAIT = 3
  const f = profile(V, [
    [tDec, 0],
    [V / DEC, -DEC],
    [WAIT, 0],
    [V / ACC, ACC],
    [30, 0],
  ])
  const ev = new Events()
  ev.push(0, { k: 'status', cur: 1, next: 2, dest: 8, vel: V, remain: 5000 })
  for (let t = gapS; t <= 20 + 1e-9; t += gapS) {
    const { s, v } = f(t)
    const a = merge.at(s)
    ev.push(t, { k: 'status', cur: a.cur, next: a.next, dest: 8, vel: Math.round(v), remain: a.remain })
  }
  for (let i = 1; i < MERGE_XS.length - 1; i++) {
    const tc = crossing(f, MERGE_XS[i], 0, 20)
    if (tc !== null) ev.push(tc, { k: 'through', link: 100 + i, from: i, to: i + 1 })
  }
  if (wait) {
    ev.push(tDec, { k: 'pass-wait', link: 103, node: 4, by: 'zcu', holder: 'B', zcu: 'Z1' })
    ev.push(tStop + WAIT, { k: 'pass-ok', link: 103, node: 4, waitMs: WAIT * 1000 })
  }
  return { events: ev.sorted(), f, STOP_AT, tStop, tGo: tStop + WAIT }
}

for (const wait of [false, true]) {
  await check(`브레이크로 노드 앞 정지${wait ? ' · 허가 대기 뒤 출발' : ''}: 관측 간격 0.2 / 1 / 2초, 표시 지연 fixed · auto · off 모두 뒤로 가지 않는다`, async () => {
    for (const gap of [0.2, 1, 2]) {
      const sc = brakeScenario(gap, wait)
      for (const display of DISPLAYS(gap)) {
        const what = `${label(display)} 간격 ${gap}s`
        const ss = await simulate(merge.index, sc.events, display, 18, display.mode === 'off' ? 300 : 1500)
        assert.ok(ss.length > 100, what)
        const lin = (p: LivePosition) => merge.lin(p.place)
        const m = motion(ss, lin)
        assert.ok(m.back <= 1, `${what}: 뒤로 ${m.back.toFixed(1)} mm`)
        if (display.mode === 'off') continue
        // 표시 지연이면 다음 관측까지 보간 — 정지점을 넘지 않고, 기록과 가깝다
        // 정지를 처음 알려 준 관측부터 마지막 정지 관측까지(간격 gap — 그 사이 언제 섰다 떠났는지는 관측으로 알 수 없다)
        const seen = Math.ceil(sc.tStop / gap - 1e-9) * gap
        const lastStill = Math.floor(sc.tGo / gap + 1e-9) * gap
        const stopped = ss.filter((s) => s.disp >= seen + 0.05 && s.disp <= lastStill)
        assert.ok(stopped.length > 10, what)
        for (const s of stopped) {
          assert.ok(Math.abs(lin(s.pos) - sc.STOP_AT) <= 2, `${what}: 정지 중 ${lin(s.pos)} ≠ ${sc.STOP_AT}`)
          if (wait) assert.equal(s.pos.state, 'waiting', what)
        }
        for (const s of ss) if (s.disp <= lastStill) assert.ok(lin(s.pos) <= sc.STOP_AT + 2, `${what}: 정지점을 넘음 ${lin(s.pos)} @${s.disp}`)
        const err = Math.max(...ss.filter((s) => s.disp > 0.3 && s.disp < 16).map((s) => Math.abs(lin(s.pos) - sc.f(s.disp).s)))
        assert.ok(err <= (gap <= 0.2 ? 30 : 2000), `${what}: 기록과 차이 ${err.toFixed(0)} mm`)
        // 출발 뒤에는 합류 노드를 지난다
        assert.ok(lin(ss[ss.length - 1].pos) > MERGE_XS[3] + 5000, what)
      }
    }
  })
}

// ---------------------------------------------------------------- 빠른 차량
const LONG = chain(Array.from({ length: 40 }, (_, i) => i * 10000))
await check('빠른 차량 8 · 10 m/s: 그린 속도가 기록 속도의 ±10% 안(6 m/s로 자르지 않음), 위치 속도 값도 그대로', async () => {
  for (const V of [8000, 10000]) {
    const ev = new Events()
    for (let t = 0; t <= 14 + 1e-9; t += 0.2) {
      const a = LONG.at(V * t)
      ev.push(t, { k: 'status', cur: a.cur, next: a.next, dest: 39, vel: V, remain: a.remain })
    }
    for (const display of DISPLAYS(0.2)) {
      const what = `${V} mm/s ${label(display)}`
      const ss = await simulate(LONG.index, ev.sorted(), display, 13, display.mode === 'off' ? 300 : 1500)
      const lin = (p: LivePosition) => LONG.lin(p.place)
      const cruise = ss.filter((s) => s.disp >= 2 && s.disp <= 11)
      assert.ok(cruise.length > 100, what)
      // 0.1초(보여 주는 시각) 넘게 떨어진 표본끼리 속도
      let j = 0
      for (let i = 0; i < cruise.length; i++) {
        while (j < cruise.length && cruise[j].disp - cruise[i].disp < 0.1) j++
        if (j >= cruise.length) break
        const v = (lin(cruise[j].pos) - lin(cruise[i].pos)) / (cruise[j].disp - cruise[i].disp)
        assert.ok(Math.abs(v / V - 1) <= 0.1, `${what}: 그린 속도 ${v.toFixed(0)} @${cruise[i].disp.toFixed(2)}`)
      }
      for (const s of cruise) assert.ok(Math.abs((s.pos.velocity ?? 0) / V - 1) <= 0.1, `${what}: velocity ${s.pos.velocity}`)
      assert.ok(motion(ss, lin).back <= 1, what)
    }
  }
})

// ---------------------------------------------------------------- 정거장 출발(링크 중간)
// 시연 발생기: 포트 자리(링크 a → b 중간)에 서면서 통과(a → b) + 도착(b)을 남기고, 서 있는 동안 cur = next = b 정지 상태 송신,
// 출발은 cur = a, next = b, remain = 링크 길이 − 포트 자리. 3D 견학은 정거장 노드에 '정차'로 선 차를 포트 자리에 그린다
const ST_XS = [0, 20000, 40000, 100000]
const station = chain(ST_XS)
const SPOT = 6000
function stationScenario(withArrival: boolean) {
  const V = 5000
  const DEC = 3000
  const ACC = 2000
  const DWELL = 6
  const tDec = (SPOT - (V * V) / (2 * DEC)) / V
  const tStop = tDec + V / DEC
  const tGo = tStop + DWELL
  const f = profile(V, [
    [tDec, 0],
    [V / DEC, -DEC],
    [DWELL, 0],
    [V / ACC, ACC],
    [30, 0],
  ])
  const ev = new Events()
  ev.push(0, { k: 'status', cur: 1, next: 2, dest: 2, vel: V, remain: 20000 })
  for (let t = 0.2; t <= 22 + 1e-9; t += 0.2) {
    if (t > tStop && t < tGo) continue
    const { s, v } = f(t)
    const a = station.at(s)
    ev.push(t, { k: 'status', cur: a.cur, next: a.next, dest: 3, vel: Math.round(v), remain: a.remain })
  }
  for (let t = tStop + 0.3; t < tGo; t += 0.512) ev.push(t, { k: 'status', cur: 2, next: 2, dest: 2, vel: 0, remain: 0 })
  if (withArrival) {
    ev.push(tStop + 0.02, { k: 'through', link: 101, from: 1, to: 2 })
    ev.push(tStop + 0.02, { k: 'arrival', node: 2 })
  }
  for (const [i, x] of [
    [1, ST_XS[1]],
    [2, ST_XS[2]],
  ] as const) {
    const tc = crossing(f, x, tGo, 22)
    if (tc !== null) ev.push(tc, { k: 'through', link: 100 + i, from: i, to: i + 1 })
  }
  return { events: ev.sorted(), f, tStop, tGo, V }
}

await check('정거장 출발(링크 중간 포트 자리): 3D 견학이 그리는 자리가 뒤로 가거나 노드로 튀지 않고, 출발 뒤 실제 자리에서 이어 간다', async () => {
  for (const withArrival of [true, false]) {
    const sc = stationScenario(withArrival)
    for (const display of DISPLAYS(0.2)) {
      const what = `${withArrival ? '도착 기록' : '도착 기록 없음'} ${label(display)}`
      const ss = await simulate(station.index, sc.events, display, 18, display.mode === 'off' ? 300 : 1500)
      const lin = (p: LivePosition) => station.lin(p.place)
      // tourEngine: 정거장 노드에 정차한 차는 포트 자리에 그린다
      const drawn = (p: LivePosition) => (p.state === 'stopped' && 'node' in p.place && p.place.node === 2 ? SPOT : lin(p))
      const m = motion(ss, drawn)
      assert.ok(m.back <= 1, `${what}: 뒤로 ${m.back.toFixed(1)} mm`)
      // off(다음 관측 모름)는 가속 중 다음 관측이 올 때마다 앞으로 따라잡는다(인과적 한계) — 튐 검사는 표시 지연에서만
      if (display.mode !== 'off') assert.ok(m.vMax <= sc.V * 1.25, `${what}: 겉보기 속도 ${m.vMax.toFixed(0)} mm/s(튐)`)
      // 서 있는 동안: 정거장 노드에 정차(이재 그림이 노드 정차를 본다)
      const parked = ss.filter((s) => s.disp >= sc.tStop + 0.6 && s.disp <= sc.tGo - 0.1)
      assert.ok(parked.length > 30, what)
      for (const s of parked) assert.deepEqual([s.pos.state, s.pos.place], ['stopped', { node: 2 }], `${what} @${s.disp}`)
      // 출발 1초 뒤: 포트 자리에서 이어 간 실제 자리(노드 2 너머가 아님)
      const after = ss.find((s) => s.disp >= sc.tGo + 1)!
      assert.equal(after.pos.state, 'moving', what)
      assert.ok(Math.abs(lin(after.pos) - sc.f(after.disp).s) <= (display.mode === 'off' ? 400 : 50), `${what}: 출발 뒤 ${lin(after.pos)} vs ${sc.f(after.disp).s}`)
    }
  }
})

// ---------------------------------------------------------------- 불규칙 관측 간격
await check('관측 간격이 0.2 · 1 · 2초로 섞여도(등속 6 m/s) 뒤로 가지 않고, 표시 지연이면 그린 속도가 일정하다', async () => {
  const V = 6000
  const ev = new Events()
  const gaps = [0.2, 0.2, 1, 0.2, 2, 0.2, 0.2, 1, 2, 1]
  let t = 0
  for (let i = 0; t <= 20; i++) {
    const a = LONG.at(V * t)
    ev.push(t, { k: 'status', cur: a.cur, next: a.next, dest: 39, vel: V, remain: a.remain })
    t += gaps[i % gaps.length]
  }
  for (const display of DISPLAYS(2)) {
    const what = label(display)
    const ss = await simulate(LONG.index, ev.sorted(), display, 18, display.mode === 'off' ? 300 : 1500)
    const lin = (p: LivePosition) => LONG.lin(p.place)
    const m = motion(ss, lin, 1)
    assert.ok(m.back <= 1, `${what}: 뒤로 ${m.back.toFixed(1)} mm`)
    if (display.mode === 'off') continue
    const cruise = ss.filter((s) => s.disp >= 2 && s.disp <= 16)
    for (const s of cruise) assert.ok(Math.abs(lin(s.pos) - V * s.disp) <= 20, `${what}: ${lin(s.pos)} vs ${V * s.disp} @${s.disp}`)
  }
})

// ---------------------------------------------------------------- 계산기 단위
await check('미리 받은 관측(preview): 분기에서도 다음 관측 쪽 갈래로 보간, ingest하면 목록에서 빠지고 다시 민다', () => {
  // 2 → 3에서 3 → 4(직선)와 3 → 9(갈래)로 나뉜다. 명령 · 경로가 없어도 다음 관측이 갈래 위면 그쪽으로
  const m = chain([0, 5000, 10000, 15000], [[9, 15000, 5000]], [[300, 3, 9]])
  const lt = new LiveTracker(m.index)
  const a = { k: 'status', cur: 2, next: 3, dest: null, vel: 5000, remain: 1000, v: 'A', t: T0, src: 'SIDEA', seq: 1 } as PositionEvent
  const len39 = m.index.linkById.get(300)!.length
  const b = { k: 'status', cur: 3, next: 9, dest: null, vel: 5000, remain: len39 - 3000, v: 'A', t: T0 + 800, src: 'SIDEA', seq: 2 } as PositionEvent
  lt.ingest(a)
  // 미리 받기 전: 분기 노드 3에서 멈춤(고르지 않음)
  assert.equal(lt.positionOf('A', T0 + 400)!.stopReason, 'ambiguous')
  lt.preview(b)
  const mid = lt.positionOf('A', T0 + 400)!
  assert.deepEqual(mid.place, { link: 300, offset: 1000 }) // 4 m를 0.8초에 같은 속도 → 반이면 2 m
  assert.equal(mid.state, 'moving')
  assert.equal(mid.headingLink, 300)
  assert.ok(Math.abs((mid.velocity ?? 0) - 5000) < 1)
  lt.ingest(b)
  // 목록이 비면 다시 민다(5 m/s × 0.2초)
  assert.deepEqual(lt.positionOf('A', T0 + 1000)!.place, { link: 300, offset: 4000 })
  // 지운 미리 받은 관측은 쓰지 않는다
  lt.preview({ ...b, t: T0 + 2000, remain: len39 - 9000, seq: 3 } as PositionEvent)
  lt.clearPreviews()
  assert.deepEqual(lt.positionOf('A', T0 + 1200)!.place, { link: 300, offset: 5000 })
})

await check('보고 속도 상한은 실시간 전용 12 m/s(재생 계산기의 6 m/s와 따로) — 9 m/s는 그대로, 20 m/s는 12 m/s로', () => {
  const lt = new LiveTracker(LONG.index)
  lt.ingest({ k: 'status', cur: 1, next: 2, dest: null, vel: 9000, remain: 10000, v: 'A', t: T0, src: 'SIDEA', seq: 1 } as PositionEvent)
  lt.ingest({ k: 'status', cur: 1, next: 2, dest: null, vel: 20000, remain: 10000, v: 'B', t: T0, src: 'SIDEA', seq: 2 } as PositionEvent)
  assert.deepEqual(lt.positionOf('A', T0 + 500)!.place, { link: 101, offset: 4500 })
  assert.equal(lt.positionOf('B', T0 + 500)!.velocity, LIVE_MAX_SPEED_MM_S)
  assert.deepEqual(lt.positionOf('B', T0 + 500)!.place, { link: 101, offset: 6000 })
})

await check('미리 민 자리보다 뒤 관측이 와도(off) 그 자리에 두었다가 따라잡으면 다시 간다 · 더 이른 시각 조회는 기억을 바꾸지 않는다', () => {
  const lt = new LiveTracker(LONG.index)
  lt.ingest({ k: 'status', cur: 1, next: 2, dest: null, vel: 5000, remain: 10000, v: 'A', t: T0, src: 'SIDEA', seq: 1 } as PositionEvent)
  assert.deepEqual(lt.positionOf('A', T0 + 1000)!.place, { link: 101, offset: 5000 })
  // 실제로는 잠깐 섰다 다시 감: 1초에 3 m만 갔고 지금 5 m/s
  lt.ingest({ k: 'status', cur: 1, next: 2, dest: null, vel: 5000, remain: 7000, v: 'A', t: T0 + 1000, src: 'SIDEA', seq: 2 } as PositionEvent)
  assert.deepEqual(lt.positionOf('A', T0 + 1100)!.place, { link: 101, offset: 5000 }) // 3.5 m — 앞서 낸 5 m에 둔다
  assert.deepEqual(lt.positionOf('A', T0 + 1000)!.place, { link: 101, offset: 3000 }) // 더 이른 시각(잡지 않음)
  assert.deepEqual(lt.positionOf('A', T0 + 1400)!.place, { link: 101, offset: 5000 }) // 따라잡음(3 + 2 = 5 m)
  assert.deepEqual(lt.positionOf('A', T0 + 1600)!.place, { link: 101, offset: 6000 })
})

await check('다음 관측을 모를 때(off) 감속 중이면 그 감속도로 멈출 거리까지만 민다', () => {
  const lt = new LiveTracker(LONG.index)
  lt.ingest({ k: 'status', cur: 1, next: 2, dest: null, vel: 3000, remain: 10000, v: 'A', t: T0, src: 'SIDEA', seq: 1 } as PositionEvent)
  lt.ingest({ k: 'status', cur: 1, next: 2, dest: null, vel: 2400, remain: 9460, v: 'A', t: T0 + 200, src: 'SIDEA', seq: 2 } as PositionEvent) // 3 m/s²
  const p = lt.positionOf('A', T0 + 600)!
  assert.ok(Math.abs(LONG.lin(p.place) - (540 + 2400 * 0.4 - 0.5 * 3000 * 0.16)) < 1e-6)
  assert.ok(Math.abs((p.velocity ?? 0) - 1200) < 1e-6)
  // 2.4 m/s에서 3 m/s²면 0.96 m에서 선다
  assert.ok(Math.abs(LONG.lin(lt.positionOf('A', T0 + 2000)!.place) - (540 + 960)) < 1e-6)
})

// ---------------------------------------------------------------- 이재 호이스트도 같은 표시 지연
await check('호이스트 이벤트는 위치와 같은 표시 지연(D = 2초)으로: 같은 발생 시각의 위치와 같은 화면 프레임(±1)에, 발생 시각보다 먼저는 없음 · off면 받는 대로', async () => {
  for (const mode of ['fixed', 'off'] as const) {
    const clock = new Clock()
    let handlers: { message(m: LiveStreamMessage): void } | null = null
    let streamSeq = 0
    const first = toWire({ k: 'status', cur: 1, next: 2, dest: null, vel: 1000, remain: 10000, v: 'A', t: T0, src: 'SIDEA', seq: 0 } as PositionEvent, 0)
    clock.t = T0 + 1500
    const transport: LiveTransport = {
      open: (h) => ((handlers = h), { close() {} }),
      snapshot: (): Promise<LiveSnapshot> => Promise.resolve({ type: 'snapshot', streamId: 's', streamSeq: 0, serverTime: clock.now(), vehicles: [{ deviceId: 'A', seq: 0, lastEventTime: T0, events: [first] }] }),
    }
    const feed = new LiveFeed(LONG.index, transport, { clock, display: mode === 'fixed' ? { mode, fixedMs: 2000 } : { mode } })
    let frame = 0
    /** 호이스트 발생 시각 → [불린 프레임, 그때 보여 주는 시각, 그때 지금 시각] */
    const fired = new Map<number, [number, number, number]>()
    feed.onHoist = (h) => fired.set(h.eventTime, [frame, feed.displayedAt, clock.now()])
    feed.start()
    await flush()
    // 상태 송신 0.2초마다(1 m/s), 호이스트는 0.1초 어긋나게와 상태 송신과 같은 시각에 번갈아
    const events: LiveWireEvent[] = []
    let seq = 0
    for (let t = 0.2; t <= 8 + 1e-9; t += 0.2) {
      const tm = Math.round(t * 1000)
      const a = LONG.at(t * 1000)
      events.push(toWire({ k: 'status', cur: a.cur, next: a.next, dest: null, vel: 1000, remain: a.remain, v: 'A', t: T0 + tm, src: 'SIDEA', seq: 0 } as PositionEvent, ++seq))
      const ht = tm % 400 === 0 ? tm : tm + 100
      events.push({ eventId: `h${seq}`, deviceId: 'A', seq: ++seq, eventTime: T0 + ht, source: 'SIDEA', kind: 'hoist', hoistMm: tm, slideMm: null, hoistTargetMm: null, slideTargetMm: null })
    }
    events.sort((x, y) => x.eventTime - y.eventTime || x.seq - y.seq)
    // 받는 순서는 순번대로 — 발생 시각만 정렬해 순번을 다시 매긴다
    events.forEach((e, i) => (e.seq = i + 1))
    const arrive = events.map((e, k) => e.eventTime + 1500 + ((k * 7919) % 400) - 200)
    for (let i = 1; i < arrive.length; i++) arrive[i] = Math.max(arrive[i], arrive[i - 1])
    /** 위치 관측이 처음 화면에 반영된 프레임(관측 시각 → 프레임) */
    const shownObs = new Map<number, number>()
    let k = 0
    for (let w = T0 + 1500; w <= T0 + 12_000; w += 1000 / 30, frame++) {
      clock.t = w
      while (k < events.length && arrive[k] <= w) handlers!.message({ type: 'delta', streamId: 's', streamSeq: ++streamSeq, serverTime: clock.now(), events: [events[k++]] })
      const p = feed.positionsAt(w)[0]
      if (p && !shownObs.has(p.observedAt)) shownObs.set(p.observedAt, frame)
    }
    const hoists = events.filter((e) => e.kind === 'hoist')
    assert.equal(fired.size, hoists.length, mode)
    for (const h of hoists) {
      const [f, disp, now] = fired.get(h.eventTime)!
      if (mode === 'off') {
        // 받는 대로: 불린 시각 − 발생 시각 = 수신 지연(1.3 ~ 1.7초) + 프레임 대기
        assert.ok(now - h.eventTime >= 1300 && now - h.eventTime <= 1800, `off: ${now - h.eventTime}`)
        continue
      }
      assert.ok(disp >= h.eventTime, `호이스트가 먼저 불림: 보여 주는 시각 ${disp - T0} < 발생 ${h.eventTime - T0}`)
      assert.ok(disp - h.eventTime <= 1000 / 30 + 1, `호이스트가 늦게 불림: ${disp - h.eventTime} ms`)
      // 같은 발생 시각의 상태 송신이 화면에 처음 반영된 프레임과 ±1
      const pf = shownObs.get(h.eventTime)
      if (pf !== undefined) assert.ok(Math.abs(pf - f) <= 1, `프레임 차이 ${pf - f} @${h.eventTime - T0}`)
    }
    if (mode === 'fixed') assert.ok([...hoists].filter((h) => shownObs.has(h.eventTime)).length >= 15)
    feed.stop()
  }
})

console.log(`\n${passed}개 통과`)
