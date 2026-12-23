// DSH-514 F4 — 서버 이벤트 축소 참고 구현(live-contract/reduce.ts)과 재생기(live-contract/replay.ts) 검사. 지어낸 맵 · 지어낸 이벤트만 쓴다.
//   node scripts/check-live-reduction.ts
// 실제 로그 실험은 scripts/f4-reduction-experiment.ts(로컬 전용, data/ 필요).
import assert from 'node:assert/strict'

import type { LiveWireEvent } from '../src/map/position/liveContract.ts'
import { LiveFeed } from '../src/map/position/liveFeed.ts'
import { linkKey } from '../src/map/railMapIndex.ts'
import { VECTOR_CASES } from './live-contract/cases.ts'
import { NO_REDUCTION, VehicleReducer, type ReductionPolicy } from './live-contract/reduce.ts'
import { arrivalOrder, describeDelay, driveReplay, ReplayServer, type DelayModel, type VehicleInput } from './live-contract/replay.ts'
import { toWireEvents, type LineResult } from './live-contract/toWire.ts'
import { ringMap } from './live-mock.ts'

const map = ringMap(30)
const linkLength = (a: number, b: number) => map.linkByEnds.get(linkKey(a, b))?.length ?? null
let passed = 0
async function test(name: string, fn: () => void | Promise<void>) {
  try {
    await fn()
    passed++
    console.log(`ok - ${name}`)
  } catch (e) {
    console.error(`FAIL - ${name}`)
    throw e
  }
}
const sentOf = (rs: LineResult[]) => rs.flatMap((r) => ('sent' in r ? [r.sent] : []))
const policy = (p: Partial<ReductionPolicy>): ReductionPolicy => ({ ...NO_REDUCTION, ...p })
function run(p: ReductionPolicy, events: LiveWireEvent[]) {
  const red = new VehicleReducer(p, linkLength)
  const out = events.map((e) => red.offer(e))
  return { red, out, sent: out.flatMap((r) => (r.action === 'send' ? [r.event] : [])) }
}

// ---------------------------------------------------------------- 지어낸 이벤트
const V = 'OHT-S001'
let off = 0
function ev(t: number, body: Record<string, unknown>, source = 'SIDEA'): LiveWireEvent {
  off++
  return { eventId: `${V}|f|${off}`, deviceId: V, seq: 0, eventTime: t, source, ...body } as LiveWireEvent
}
const st = (t: number, cur: number, next: number | null, remain: number | null, vel: number | null) =>
  ev(t, { kind: 'status', curNode: cur, nextNode: next, remainMm: remain, speedMmS: vel, destNode: null })
const wait = (t: number, node: number) => ev(t, { kind: 'pass-wait', linkId: node - 1, node, by: 'zcu', holder: null, zcu: null })
const ok = (t: number, node: number) => ev(t, { kind: 'pass-ok', linkId: node - 1, node, waitMs: null })
const thr = (t: number, from: number, to: number) => ev(t, { kind: 'through', linkId: from, fromNode: from, toNode: to })
const go = (t: number, from: number, to: number, source = 'SIDEB') => ev(t, { kind: 'go', fromNode: from, toNode: to, stopNode: null }, source)
const heard = (t: number) => ev(t, { kind: 'heard' })

/** 모든 정책 조합(검사용) */
const POLICIES: ReductionPolicy[] = []
for (const wait of [{ kind: 'all' }, { kind: 'first' }, { kind: 'every', everyMs: 1000 }] as const)
  for (const status of [{ kind: 'all' }, { kind: 'change', keepaliveMs: 1000 }, { kind: 'min-interval', ms: 500 }] as const)
    for (const heard of [{ kind: 'all' }, { kind: 'aggregate', ms: 2000 }] as const)
      for (const go of [{ kind: 'all' }, { kind: 'window', windowMs: 1000 }, { kind: 'until-departed' }] as const) POLICIES.push({ wait, status, heard, go, livenessMs: 2000 })

/** 차량 하나가 고리를 도는 지어낸 기록: 상태 송신 208ms · 노드마다 통과 · 분기 앞 주행 명령 2벌 · 대기 반복 · 허가 · heard 30ms */
function vehicleStream(start: number, durationMs: number, firstNode: number, waitAt?: { t: number; ms: number }): LiveWireEvent[] {
  const out: LiveWireEvent[] = []
  const speed = 2000 // mm/s, 링크 1,000mm → 0.5초마다 노드
  const node = (t: number) => ((firstNode - 1 + Math.floor(((t - start) * speed) / 1000 / 1000)) % 30) + 1
  const remain = (t: number) => 1000 - ((((t - start) * speed) / 1000) % 1000)
  for (let t = start; t < start + durationMs; t += 10) {
    const k = t - start
    if (k % 30 === 0) out.push(heard(t))
    if (k % 208 === 0) {
      const c = node(t)
      out.push(st(t, c, (c % 30) + 1, Math.round(remain(t)), speed))
    }
    if (k > 0 && k % 500 === 0) {
      const to = node(t)
      out.push(thr(t, ((to + 28) % 30) + 1, to))
    }
    // 분기 노드(1 · 11 · 21) 도착 1초 전: 주행 명령 SIDEA · SIDEB 2벌(20ms 차이)
    if (k % 500 === 0) {
      const ahead = node(t + 1000)
      if ((ahead - 1) % 10 === 0 && ahead !== node(t)) {
        out.push(go(t, ahead, (ahead % 30) + 1, 'SIDEA'))
        out.push(go(t + 20, ahead, (ahead % 30) + 1, 'SIDEB'))
      }
    }
    if (waitAt && t >= waitAt.t && t < waitAt.t + waitAt.ms && k % 100 === 0) out.push(wait(t, (node(waitAt.t) % 30) + 1 + 1))
    if (waitAt && t === waitAt.t + waitAt.ms) out.push(ok(t, (node(waitAt.t) % 30) + 1 + 1))
  }
  return out.sort((a, b) => a.eventTime - b.eventTime)
}

// ---------------------------------------------------------------- 검사
await test('축소를 모두 끄면 F1 변환 기준선(toWireEvents d3 켬)과 같다 — 공통 검증 데이터 전 변형', () => {
  let n = 0
  for (const c of VECTOR_CASES)
    for (const v of [...(c.tracker ?? []), ...(c.snapshot ?? [])]) {
      if ('convert' in v && v.convert?.d3 === false) continue
      const base = sentOf(toWireEvents(v.lines))
      const ours = run(NO_REDUCTION, sentOf(toWireEvents(v.lines, { d3: false }))).sent
      assert.deepEqual(ours, base, `${c.id} ${v.name}`)
      n++
    }
  assert.ok(n >= 19, `변형 ${n}개`)
})

await test('모든 정책 조합에서 차량별 seq는 보낸 것만 1부터 빈틈 없이', () => {
  const s = vehicleStream(0, 60_000, 3, { t: 10_000, ms: 4000 })
  for (const p of POLICIES) {
    const sent = run(p, s).sent
    sent.forEach((e, i) => assert.equal(e.seq, i + 1))
  }
})

await test('D3는 축소보다 먼저: 허가보다 이른 옛 대기는 모든 정책에서 버리고, 허가 뒤 늦은 다시 대기는 첫 건만 정책에서도 보낸다', () => {
  for (const p of POLICIES) {
    const r = run(p, [wait(0, 5), wait(100, 5), ok(300, 5), wait(250, 5), wait(400, 5)])
    assert.deepEqual(r.out[3], { action: 'drop', reason: 'd3' })
    assert.equal(r.out[4].action, 'send')
    assert.equal(r.out[4].action === 'send' && r.out[4].event.kind, 'pass-wait')
  }
})

await test('대기: 첫 건만 = 구간 첫 건, 1초 간격 = 0 · 1 · 2초, 다른 노드 대기 · 그 노드 도달은 구간을 닫는다', () => {
  const reps = Array.from({ length: 30 }, (_, i) => wait(i * 100, 5))
  const kinds = (p: ReductionPolicy, es: LiveWireEvent[]) => run(p, es).sent.filter((e) => e.kind === 'pass-wait').map((e) => e.eventTime)
  assert.deepEqual(kinds(policy({ wait: { kind: 'first' } }), reps), [0])
  assert.deepEqual(kinds(policy({ wait: { kind: 'every', everyMs: 1000 } }), reps), [0, 1000, 2000])
  assert.equal(kinds(NO_REDUCTION, reps).length, 30)
  assert.deepEqual(kinds(policy({ wait: { kind: 'first' } }), [wait(0, 5), wait(100, 7), wait(200, 5)]), [0, 100, 200])
  assert.deepEqual(kinds(policy({ wait: { kind: 'first' } }), [wait(0, 5), st(50, 5, 6, 900, 1000), wait(100, 5)]), [0, 100])
})

await test('status: 바뀔 때만은 키(노드 · 다음 · 목적지 · 속도 200mm/s 칸)가 같으면 keepalive까지 줄이고, 이른 시각 송신은 줄이지 않는다', () => {
  const p = policy({ status: { kind: 'change', keepaliveMs: 1000 } })
  const s = [st(0, 1, 2, 900, 2000), st(208, 1, 2, 500, 2040), st(416, 1, 2, 100, 2000), st(1040, 1, 2, 50, 2000), st(1100, 1, 2, 40, 2600), st(1000, 1, 2, 60, 2600)]
  assert.deepEqual(run(p, s).sent.map((e) => e.eventTime), [0, 1040, 1100, 1000])
  const m = policy({ status: { kind: 'min-interval', ms: 500 } })
  assert.deepEqual(run(m, [st(0, 1, 2, 900, 0), st(208, 2, 3, 900, 2000), st(520, 2, 3, 300, 2000)]).sent.map((e) => e.eventTime), [0, 520])
})

await test('heard 합치기: 마지막으로 보낸 이벤트(종류 무관) 뒤 2초가 지났을 때만, 보낸 이벤트 사이 간격 ≤ 2초 + 줄 간격', () => {
  const s = Array.from({ length: 400 }, (_, i) => heard(i * 50))
  s.push(st(5000, 1, 2, 500, 1000))
  s.sort((a, b) => a.eventTime - b.eventTime)
  const sent = run(policy({ heard: { kind: 'aggregate', ms: 2000 } }), s).sent
  assert.deepEqual(sent.map((e) => e.eventTime), [0, 2000, 4000, 5000, 7000, 9000, 11000, 13000, 15000, 17000, 19000])
})

await test('보내지 않은 이벤트는 무수신 판단용 heard로(2초 간격) — 대기만 이어지는 차량도 끊김으로 보이지 않는다', () => {
  const s = Array.from({ length: 100 }, (_, i) => wait(i * 100, 5))
  const r = run(policy({ wait: { kind: 'first' } }), s)
  assert.deepEqual(r.sent.map((e) => `${e.kind}@${e.eventTime}`), ['pass-wait@0', 'heard@2000', 'heard@4000', 'heard@6000', 'heard@8000'])
  assert.equal(r.red.stats.livenessHeard, 4)
  assert.equal(r.red.stats.suppressed['pass-wait'], 99)
})

await test('go: 1초 창은 같은 (출발, 도착) 다시 온 것만 버리고 도착이 바뀐 명령은 보낸다', () => {
  const r = run(policy({ go: { kind: 'window', windowMs: 1000 } }), [go(0, 1, 2, 'SIDEA'), go(30, 1, 2), go(40, 1, 6), go(1500, 1, 2)])
  assert.deepEqual(r.out.map((x) => x.action === 'send' && x.event.kind === 'go'), [true, false, true, true])
})

await test('go: 떠날 때까지는 D1 기준(통과 from · from에서 나가는 링크 위 status)으로 지우고, 노드 위 status · 도착으로는 지우지 않는다', () => {
  const p = policy({ go: { kind: 'until-departed' } })
  const isGo = (r: ReturnType<typeof run>) => r.out.map((x) => (x.action === 'send' && x.event.kind === 'go' ? x.event.eventTime : null)).filter((x) => x !== null)
  assert.deepEqual(isGo(run(p, [go(0, 1, 2), go(5000, 1, 2), thr(6000, 1, 2), go(9000, 1, 2)])), [0, 9000])
  assert.deepEqual(isGo(run(p, [go(0, 1, 2), st(100, 1, 2, 500, 1000), go(200, 1, 2)])), [0, 200])
  assert.deepEqual(isGo(run(p, [go(0, 1, 2), st(100, 1, null, null, 0), ev(150, { kind: 'arrival', node: 1 }), go(200, 1, 2)])), [0])
  assert.deepEqual(isGo(run(p, [go(0, 1, 2), go(100, 1, 6), go(200, 1, 2)])), [0, 100, 200])
})

await test('리뷰 반영: 이미 지난 노드의 늦게 온 대기는 구간을 열지 않는다 — 다시 다가올 때의 첫 대기를 버리지 않음', () => {
  const r = run(policy({ wait: { kind: 'first' } }), [thr(100, 4, 5), st(150, 5, 6, 900, 1000), wait(50, 5), st(600, 6, 7, 900, 1000), wait(5000, 5)])
  assert.deepEqual(r.sent.filter((e) => e.kind === 'pass-wait').map((e) => e.eventTime), [50, 5000])
})

await test('최종 리뷰 반영: 다른 노드의 늦은 옛 대기를 그대로 보냈으면 열린 구간의 다음 대기를 한 번 다시 보낸다(계산기가 덮어쓴 대기 바로잡기)', () => {
  const r = run(policy({ wait: { kind: 'first' } }), [thr(100, 4, 5), wait(200, 8), wait(50, 5), wait(300, 8), wait(400, 8)])
  assert.deepEqual(r.sent.filter((e) => e.kind === 'pass-wait').map((e) => e.eventTime), [200, 50, 300])
})

await test('리뷰 반영: go 떠날 때까지도 계산기 명령 유효 기간(5분, 1분 여유) · 출발 노드 8개 상한을 따라 다시 보낸다, 1초 창은 A→B · A→C · A→B를 모두 보낸다', () => {
  const sentGo = (p: ReductionPolicy, es: LiveWireEvent[]) => run(p, es).sent.filter((e) => e.kind === 'go').length
  const g2 = policy({ go: { kind: 'until-departed' } })
  // 만료(5분) 1분 전부터는 사본을 다시 보낸다 — 계산기는 '쓰는 시점' 기준으로 5분이 지난 명령을 쓰지 않는다
  assert.equal(sentGo(g2, [go(0, 1, 2), go(239_000, 1, 2)]), 1)
  assert.equal(sentGo(g2, [go(0, 1, 2), go(241_000, 1, 2)]), 2)
  const many = [1, 3, 5, 7, 9, 11, 13, 15, 17].map((n, i) => go(i * 10, n, n + 1))
  assert.equal(sentGo(g2, [...many, go(200, 1, 2)]), 10)
  assert.equal(sentGo(policy({ go: { kind: 'window', windowMs: 1000 } }), [go(0, 1, 2), go(100, 1, 6), go(200, 1, 2)]), 3)
})

await test('리뷰 반영: 지연으로 옛 관측이 늦게 도착해도 Snapshot은 발생 시각 기준 최신 상태로 세운다', () => {
  const es = [st(1000, 3, 4, 500, 1000), st(900, 2, 3, 500, 1000)]
  const v: VehicleInput = { deviceId: V, events: es, file: Int32Array.from([0, 1]), line: Int32Array.from([1, 1]) }
  // 묶음 간격을 아주 길게 — 두 줄이 같은 묶음에 들어가 파일 순서(1000 → 900)로 도착한다
  const server = new ReplayServer([v], { policy: NO_REDUCTION, delay: { kind: 'flush', periodMs: 10_000_000, seed: 1 }, linkLength })
  const snap = server.snapshotAt(20_000_000)
  const sts = snap.vehicles[0].events.filter((e) => e.kind === 'status')
  assert.deepEqual(sts.map((e) => e.eventTime), [1000])
})

await test('지연 모델: 고정은 순서 유지, 줄마다는 시드로 결정적, 파일 묶음은 파일 안 순서 유지 · 0 ≤ 지연 < 묶음 간격', () => {
  const es = vehicleStream(0, 20_000, 3)
  const file = Int32Array.from(es, (e) => (e.source === 'SIDEA' ? 0 : 1))
  const v: VehicleInput = { deviceId: V, events: es, file, line: Int32Array.from(es, (_, i) => i) }
  const o0 = arrivalOrder(v, { kind: 'fixed', ms: 300 }, 0)
  assert.deepEqual([...o0.order], es.map((_, i) => i))
  const a = arrivalOrder(v, { kind: 'per-event', meanMs: 100, seed: 1 }, 0)
  assert.deepEqual([...a.order], [...arrivalOrder(v, { kind: 'per-event', meanMs: 100, seed: 1 }, 0).order])
  assert.notDeepEqual([...a.order], [...arrivalOrder(v, { kind: 'per-event', meanMs: 100, seed: 2 }, 0).order])
  const f = arrivalOrder(v, { kind: 'flush', periodMs: 1000, seed: 3 }, 0)
  const lastIdx = [-1, -1]
  for (const i of f.order) {
    assert.ok(i > lastIdx[file[i]], '파일 안 순서')
    lastIdx[file[i]] = i
    const d = f.r[i] - es[i].eventTime
    assert.ok(d >= 0 && d < 1000, `지연 ${d}`)
  }
})

await test('재생기: 기준선 · 조합 정책 · 지연에서 수신 모듈이 끝까지 live, 재동기화 0, (축소 없으면) 중간 합류 Snapshot이 계속 받은 위치와 같다', async () => {
  const inputs: VehicleInput[] = [0, 1, 2].map((i) => {
    const es = vehicleStream(1_000_000, 30_000, 3 + i * 7, i === 0 ? { t: 1_008_000, ms: 3000 } : undefined).map((e) => ({ ...e, deviceId: `OHT-S00${i}`, eventId: e.eventId.replace(V, `OHT-S00${i}`) }) as LiveWireEvent)
    return { deviceId: `OHT-S00${i}`, events: es, file: Int32Array.from(es, (e) => (e.source === 'SIDEA' ? 0 : 1)), line: Int32Array.from(es, (_, k) => k) }
  })
  const combos: [ReductionPolicy, DelayModel][] = [
    [NO_REDUCTION, { kind: 'none' }],
    [{ wait: { kind: 'first' }, status: { kind: 'change', keepaliveMs: 1000 }, heard: { kind: 'aggregate', ms: 2000 }, go: { kind: 'window', windowMs: 1000 }, livenessMs: 2000 }, { kind: 'none' }],
    [NO_REDUCTION, { kind: 'flush', periodMs: 1000, seed: 1 }],
  ]
  for (const [p, d] of combos) {
    const server = new ReplayServer(inputs, { policy: p, delay: d, linkLength })
    let liveSteps = 0
    let steps = 0
    let joinChecked = 0
    const r = await driveReplay({
      server,
      makeFeed: (transport, clock) => new LiveFeed(map, transport, { clock }),
      start: 1_002_000,
      end: 1_032_000,
      stepMs: 100,
      joins: [1_015_000],
      onStep(t, main, joins) {
        steps++
        if (main.isLive) liveSteps++
        for (const j of joins) {
          // 축소하면 본 수신은 보낸 것만, Snapshot은 축소 전 상태로 세우므로 자리가 다를 수 있다 — 같아야 하는 것은 축소를 끈 경우
          if (t !== j.at || p !== NO_REDUCTION) continue
          const a = new Map(main.positionsAt(t).map((x) => [x.vehicleId, x]))
          for (const b of j.feed.positionsAt(t)) {
            assert.deepEqual(b.place, a.get(b.vehicleId)!.place, `합류 ${b.vehicleId}`)
            joinChecked++
          }
        }
      },
    })
    assert.equal(liveSteps, steps)
    assert.equal(r.main.stats.resyncs, 0, JSON.stringify([describeDelay(d), r.main.stats.resyncReasons]))
    assert.equal(r.main.tracker.stats.unknown, 0)
    assert.equal(joinChecked, p === NO_REDUCTION ? 3 : 0)
    assert.equal(server.pending, 0)
    assert.equal(r.main.positionsAt(1_032_000).length, 3)
  }
})

console.log(`\n${passed} passed`)
