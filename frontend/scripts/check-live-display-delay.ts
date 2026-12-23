// DSH-514 실시간 위치 표시 지연(position/displayDelay.ts · LiveFeed display 옵션) 검사. 지어낸 고리 맵 · 지어낸 차량만 쓴다.
//   node scripts/check-live-display-delay.ts
import assert from 'node:assert/strict'

import { DisplayDelay, EventDelayQueue, type DisplayDelayConfig } from '../src/map/position/displayDelay.ts'
import type { LiveSnapshot, LiveStreamMessage, LiveWireEvent } from '../src/map/position/liveContract.ts'
import { LiveFeed, type LiveClock, type LiveTransport } from '../src/map/position/liveFeed.ts'
import { LiveSession, type LiveSource } from '../src/map/position/liveSession.ts'
import type { LivePosition } from '../src/map/position/live.ts'
import type { PositionEvent } from '../src/map/position/normalize.ts'
import { linkKey } from '../src/map/railMapIndex.ts'
import { NO_REDUCTION } from './live-contract/reduce.ts'
import { driveReplay, ReplayServer, type DelayModel, type ReplayTransport, type VehicleInput } from './live-contract/replay.ts'
import { FakeClock, flush, ringMap } from './live-mock.ts'

const map = ringMap(30)
const linkLength = (a: number, b: number) => map.linkByEnds.get(linkKey(a, b))?.length ?? null
let passed = 0
async function test(name: string, fn: () => void | Promise<void>) {
  try {
    await fn()
    passed++
    console.log(`ok - ${name}`)
  } catch (e) {
    console.error(`FAIL - ${name}: ${e instanceof Error ? e.message.split('\n')[0] : e}`)
    if (!process.env.KEEP_GOING) throw e
    process.exitCode = 1
  }
}

// ---------------------------------------------------------------- 지어낸 차량: 고리를 2 m/s로 돈다(링크 1,000 mm → 0.5초마다 노드)
const T0 = 1_000_000
const SPEED = 2000
/** 참값: 시각 t의 고리 위 거리(mm, 노드 1 기준) */
const trueDist = (t: number, first: number) => ((first - 1) * 1000 + ((t - T0) * SPEED) / 1000) % 30_000
/** 위치 → 고리 위 거리. 고리 링크(1 ~ 30) 밖(분기 지름길)이면 null */
function placeDist(p: LivePosition): number | null {
  const pl = p.place
  if ('node' in pl) return (pl.node - 1) * 1000
  if (pl.link > 30) return null
  return (pl.link - 1) * 1000 + pl.offset
}
const ringErr = (a: number, b: number) => {
  const d = Math.abs(a - b) % 30_000
  return Math.min(d, 30_000 - d)
}
function vehicle(id: string, first: number, ms: number): VehicleInput {
  const out: LiveWireEvent[] = []
  let off = 0
  const ev = (t: number, body: Record<string, unknown>, source = 'SIDEA') => out.push({ eventId: `${id}|f|${++off}`, deviceId: id, seq: 0, eventTime: t, source, ...body } as LiveWireEvent)
  const nodeAt = (t: number) => Math.floor(trueDist(t, first) / 1000) + 1
  for (let k = 0; k < ms; k += 2) {
    const t = T0 + k
    if (k % 208 === 0) {
      const c = nodeAt(t)
      ev(t, { kind: 'status', curNode: c, nextNode: (c % 30) + 1, remainMm: Math.round(1000 - (trueDist(t, first) % 1000)), speedMmS: SPEED, destNode: null })
    }
    if (k > 0 && k % 500 === 0) {
      const to = nodeAt(t)
      ev(t, { kind: 'through', linkId: ((to + 28) % 30) + 1, fromNode: ((to + 28) % 30) + 1, toNode: to })
    }
    // 분기 노드(1 · 11 · 21)에 닿기 1.5초 전 주행 명령(고리 쪽으로)
    if (k % 500 === 0) {
      const ahead = nodeAt(t + 1500)
      if ((ahead - 1) % 10 === 0 && ahead !== nodeAt(t + 1000)) ev(t, { kind: 'go', fromNode: ahead, toNode: (ahead % 30) + 1, stopNode: null }, 'SIDEB')
    }
    if (k % 50 === 0) ev(t, { kind: 'heard' })
  }
  out.sort((a, b) => a.eventTime - b.eventTime)
  return { deviceId: id, events: out, file: Int32Array.from(out, (e) => (e.source === 'SIDEA' ? 0 : 1)), line: Int32Array.from(out, (_, i) => i) }
}
const FIRST = [3, 10, 17]
const inputs = FIRST.map((f, i) => vehicle(`OHT-D00${i}`, f, 40_000))

interface ReplayOptions {
  display?: Partial<DisplayDelayConfig>
  /** 브라우저 시계가 서버보다 이만큼 앞섬(ms) */
  clockSkewMs?: number
  /** 이 시각에 서버가 resync-required를 보낸다 */
  resyncAt?: number
  /** 이 시각부터 잰다 */
  from?: number
  /** 입력(기본: 차량 3대 40초) · 끝 시각 */
  inputs?: VehicleInput[]
  end?: number
  /** 수신 시작(첫 Snapshot) 시각 — 기본 T0 + 2초 */
  start?: number
}

/** 재생: 수집 지연 모델 아래에서 표시 지연을 켜고 끈 두 가지. 화면처럼 serverNow()로 묻고, 위치는 '보여 준 시각(p.at)'의 참값과 비교한다 */
async function replay(delay: DelayModel, display: 'off' | 'auto', o: ReplayOptions = {}) {
  const server = new ReplayServer(o.inputs ?? inputs, { policy: NO_REDUCTION, delay, linkLength })
  const errs: number[] = []
  // 처음 연결(Snapshot = start) 뒤: 첫 위치까지 걸린 시간 · 처음 3초 동안 예측 상한 표본 · 1초마다 기록(시각, D, 상한, 무수신, 위치 수)
  let firstPositionMs: number | null = null
  let startupLimited = 0
  let startupMoving = 0
  const timeline: [number, number, number, number, number][] = []
  let limited = 0
  let wrong = 0
  let offline = 0
  let samples = 0
  const shownDelay: number[] = []
  let lastAt = -Infinity
  let backwards = 0
  let freeze = 0
  let maxFreezeMs = 0
  let tp: ReplayTransport | null = null
  const r = await driveReplay({
    server,
    makeFeed: (transport, clock) => {
      tp = transport
      const skew = o.clockSkewMs ?? 0
      const c: LiveClock = skew ? { now: () => clock.now() + skew, setTimeout: (fn, ms) => clock.setTimeout(fn, ms), clearTimeout: (h) => clock.clearTimeout(h) } : clock
      const f = new LiveFeed(map, transport, { clock: c, display: { mode: display, ...o.display } })
      f.positionsAt(c.now()) // 첫 Snapshot 전에도 화면은 매 프레임 묻는다(브라우저 시계)
      return f
    },
    start: o.start ?? T0 + 2000,
    end: o.end ?? T0 + 36_000,
    stepMs: 100,
    onStep(t, main) {
      if (o.resyncAt === t) tp!.broadcast({ type: 'resync-required', streamId: server.streamId, reason: 'test' })
      const ps = main.positionsAt(main.serverNow())
      const start = o.start ?? T0 + 2000
      if (ps.length && firstPositionMs === null) firstPositionMs = t - start
      if (t < start + 3000) for (const p of ps) if (p.state === 'moving') {
        startupMoving++
        if (p.predictionLimited) startupLimited++
      }
      if ((t - T0) % 1000 === 0) timeline.push([(t - T0) / 1000, main.displayDelayMs, ps.filter((p) => p.predictionLimited).length, ps.filter((p) => p.state === 'offline').length, ps.length])
      if (t < (o.from ?? T0 + 10_000) || !ps.length) return // 지연 추정 · 화면 시각이 자리 잡은 뒤
      const at = ps[0].at
      if (at < lastAt) backwards++
      freeze = at === lastAt ? freeze + 100 : 0
      maxFreezeMs = Math.max(maxFreezeMs, freeze)
      lastAt = Math.max(lastAt, at)
      shownDelay.push(main.serverNow() - at)
      for (const p of ps) {
        samples++
        if (p.state === 'offline') offline++
        const i = Number(p.vehicleId.slice(-1))
        const d = placeDist(p)
        if (d === null) {
          wrong++
          continue
        }
        errs.push(ringErr(d, trueDist(p.at, FIRST[i])))
        if (p.predictionLimited) limited++
      }
    },
  })
  errs.sort((a, b) => a - b)
  const q = (p: number) => errs[Math.min(errs.length - 1, Math.floor(p * (errs.length - 1)))]
  return { p95: q(0.95), max: q(1), limited: limited / samples, wrong, offline, samples, shownDelay, backwards, maxFreezeMs, feed: r.main, firstPositionMs, startupLimited, startupMoving, timeline }
}

await test('표시 지연 추정: 도착 지연의 p95 + 여유를 바로 쓰고, 이후에는 1초에 0.1초까지만 바꾼다', () => {
  // 창을 3초로 줄여 '옛 표본이 빠진 뒤의 변화 속도'만 본다(기본 창 30초는 옛 큰 지연을 더 오래 기억 — 보수적)
  const d = new DisplayDelay({ mode: 'auto', windowMs: 3000 })
  for (let i = 0; i < 200; i++) d.observe(T0 + i * 10, 2900 + (i % 21) * 10) // 2,900 ~ 3,100 ms
  const first = d.delayAt(T0 + 2000)
  assert.ok(first >= 3250 && first <= 3400, `처음 D ${first}`)
  for (let i = 0; i < 400; i++) d.observe(T0 + 2000 + i * 10, 500) // 지연이 0.5초로 줄어듦
  const later = d.delayAt(T0 + 7000) // 5초 뒤: 최대 0.5초만 줄어든다
  assert.ok(Math.abs(first - later - 500) < 1e-6, `5초 동안 ${first - later} ms 줄어듦(상한 500)`)
  // 화면 시각(지금 − D)은 뒤로 가지 않는다
  let prev = -Infinity
  for (let now = T0 + 7000; now < T0 + 40_000; now += 100) {
    if (now % 3000 === 0) for (let i = 0; i < 50; i++) d.observe(now, now % 6000 === 0 ? 4800 : 200)
    const shown = now - d.delayAt(now)
    assert.ok(shown >= prev, '화면 시각이 뒤로 감')
    prev = shown
  }
})

await test('표시 지연 설정: 상한 · 하한 · 고정 · 끔, 잘못된 값은 거부', () => {
  const big = new DisplayDelay({ mode: 'auto', maxMs: 2000 })
  big.observe(T0, 9000)
  assert.equal(big.delayAt(T0 + 1000), 2000)
  assert.equal(new DisplayDelay({ mode: 'fixed', fixedMs: 1234 }).delayAt(T0), 1234)
  assert.equal(new DisplayDelay().delayAt(T0), 0)
  assert.equal(new DisplayDelay().enabled, false)
  // 첫 표본 전: snapshot · hold(기본) = 상한(보류가 끝난 뒤 보여 주는 값), min = 하한, default = 기본값
  assert.equal(new DisplayDelay({ mode: 'auto', minMs: 700 }).delayAt(T0), 5000)
  assert.equal(new DisplayDelay({ mode: 'auto', minMs: 700, startup: 'min' }).delayAt(T0), 700)
  assert.equal(new DisplayDelay({ mode: 'auto', startup: 'default', startupDefaultMs: 1200 }).delayAt(T0), 1200)
  assert.throws(() => new DisplayDelay({ startup: 'soon' as never }))
  assert.throws(() => new DisplayDelay({ slewPerSec: 1 }))
  assert.throws(() => new DisplayDelay({ quantile: 1.5 }))
  assert.throws(() => new DisplayDelay({ minMs: 10, maxMs: 5 }))
  assert.throws(() => new DisplayDelay({ mode: 'later' as never }))
})

await test('대기열: 발생 시각순, 같은 시각은 넣은 순서', () => {
  const q = new EventDelayQueue()
  const e = (t: number, v: string) => ({ k: 'heard', v, t, src: 'SIDEA', seq: 0 }) as PositionEvent
  for (const [t, v] of [[30, 'a'], [10, 'b'], [20, 'c'], [10, 'd'], [40, 'e']] as const) q.push(e(t, v))
  const got: string[] = []
  q.drainUntil(20, (x) => got.push(x.v))
  assert.deepEqual(got, ['b', 'd', 'c'])
  assert.equal(q.size, 2)
  q.clear()
  assert.equal(q.size, 0)
})

await test('수집 지연 3초(고정): 표시 지연을 켜면 예측 상한 0 · 오차 p95 < 50 mm, 끄면 상한에 걸려 수 m 뒤처진다', async () => {
  const off = await replay({ kind: 'fixed', ms: 3000 }, 'off')
  const on = await replay({ kind: 'fixed', ms: 3000 }, 'auto')
  assert.ok(off.limited > 0.9, `끔: 예측 상한 비율 ${off.limited}`)
  assert.ok(off.p95 > 1000, `끔: 오차 p95 ${off.p95}`)
  assert.equal(on.limited, 0)
  assert.ok(on.p95 < 50, `켬: 오차 p95 ${on.p95}`)
  assert.equal(on.wrong, 0)
  assert.equal(on.backwards, 0)
  assert.ok(on.maxFreezeMs <= 100, `켬: 화면 시각이 ${on.maxFreezeMs} ms 멈춤`)
  const d = on.shownDelay.sort((a, b) => a - b)
  assert.ok(d[0] >= 3000 && d[d.length - 1] <= 3600, `보여 준 지연 ${d[0]} ~ ${d[d.length - 1]} ms`)
  assert.equal(on.feed.stats.resyncs, 0)
})

await test('수집 1초 묶음(Fluent Bit Flush 1 흉내) · 지연 없음에서도 켜면 오차가 커지지 않는다', async () => {
  for (const delay of [{ kind: 'flush', periodMs: 1000, seed: 1 }, { kind: 'none' }] as DelayModel[]) {
    const on = await replay(delay, 'auto')
    assert.equal(on.limited, 0, `${delay.kind}: 예측 상한`)
    assert.ok(on.p95 < 50, `${delay.kind}: 오차 p95 ${on.p95}`)
    assert.equal(on.wrong, 0)
    assert.equal(on.backwards, 0)
    assert.ok(on.maxFreezeMs <= 100, `${delay.kind}: 화면 시각이 ${on.maxFreezeMs} ms 멈춤`)
  }
})

await test('리뷰 반영: 처음 D가 정해질 때 화면 시각을 다시 잡아 시작 직후에도 멈추지 않는다', async () => {
  const on = await replay({ kind: 'fixed', ms: 3000 }, 'auto', { from: T0 + 6000 })
  assert.ok(on.maxFreezeMs <= 100, `시작 직후 화면 시각이 ${on.maxFreezeMs} ms 멈춤`)
  assert.equal(on.limited, 0)
})

await test('리뷰 반영: 브라우저 시계가 서버보다 30초 빨라도 첫 Snapshot 뒤 화면 시각을 서버 기준으로 잡는다(멈춤 · 무수신 없음)', async () => {
  // auto(처음 D가 정해질 때 다시 잡음)와 fixed(그런 계기가 없음 — Snapshot 때 다시 잡기 · 동기화 전 대기만 지킨다) 둘 다
  for (const display of [{}, { mode: 'fixed' as const, fixedMs: 3300 }]) {
    const on = await replay({ kind: 'fixed', ms: 3000 }, 'auto', { clockSkewMs: 30_000, from: T0 + 6000, display })
    assert.equal(on.offline, 0, `${display.mode ?? 'auto'}: 무수신 표본`)
    assert.ok(on.maxFreezeMs <= 100, `${display.mode ?? 'auto'}: 화면 시각이 ${on.maxFreezeMs} ms 멈춤`)
    assert.ok(on.p95 < 50, `${display.mode ?? 'auto'}: 오차 p95 ${on.p95}`)
    const d = on.shownDelay.sort((a, b) => a - b)
    assert.ok(d[0] >= 3000 && d[d.length - 1] <= 3600, `${display.mode ?? 'auto'}: 보여 준 지연 ${d[0]} ~ ${d[d.length - 1]} ms`)
  }
})

await test('리뷰 반영: 표시 지연을 켠 채 다시 맞춤(resync)해도 이어서 정확하다', async () => {
  const on = await replay({ kind: 'fixed', ms: 3000 }, 'auto', { resyncAt: T0 + 20_000 })
  assert.equal(on.feed.stats.resyncs, 1)
  assert.equal(on.feed.state, 'live')
  assert.equal(on.wrong, 0)
  assert.ok(on.p95 < 50, `오차 p95 ${on.p95}`)
  assert.ok(on.maxFreezeMs <= 500, `다시 맞춤 뒤 화면 시각이 ${on.maxFreezeMs} ms 멈춤`)
})

await test('리뷰 반영: 지연이 상한(maxMs)보다 길면 D는 상한에 머물고, 늦게 온 이벤트는 바로 넣어 계산기가 민다', async () => {
  const off = await replay({ kind: 'fixed', ms: 3000 }, 'off')
  const capped = await replay({ kind: 'fixed', ms: 3000 }, 'auto', { display: { maxMs: 1500 } })
  const d = capped.shownDelay.sort((a, b) => a - b)
  assert.ok(d[0] >= 1500 - 1 && d[d.length - 1] <= 1500 + 1, `보여 준 지연 ${d[0]} ~ ${d[d.length - 1]} ms`)
  assert.equal(capped.backwards, 0)
  assert.ok(capped.p95 < off.p95, `상한 1.5초 p95 ${capped.p95} < 끔 ${off.p95}`)
})

// ---------------------------------------------------------------- 결함 ① 재전송 · 결함 ④ 처음 연결 · D 상한(실서버 검증에서 찾은 것)
/** 차량 0의 이벤트 중 [from, to) 발생분을 새 식별자로 한 번 더(에이전트가 파일을 처음부터 다시 보낸 것 — 서버 중복 기억 밖) */
function withResend(base: VehicleInput[], from: number, to: number): VehicleInput[] {
  return base.map((v, vi) => {
    if (vi !== 0) return v
    const copies = v.events.filter((e) => e.eventTime >= from && e.eventTime < to).map((e) => ({ ...e, eventId: e.eventId + '|resend' }))
    const events = [...v.events, ...copies]
    return { deviceId: v.deviceId, events, file: Int32Array.from(events, (e, i) => (i >= v.events.length ? 2 : e.source === 'SIDEA' ? 0 : 1)), line: Int32Array.from(events, (_, i) => i) }
  })
}
const resendArrival = (resendAt: number, lag = 3000): DelayModel => ({
  kind: 'custom',
  label: `재전송@${resendAt}`,
  arrival: (e, i) => (e.eventId.endsWith('|resend') ? resendAt + i * 0.01 : e.eventTime + lag),
})

await test('결함 ①: 서버 중복 기억 밖의 옛 이벤트가 재전송돼도 D가 늘지 않는다(위치도 그대로)', async () => {
  const on = await replay(resendArrival(T0 + 20_000), 'auto', { inputs: withResend(inputs, T0 + 2000, T0 + 15_000) })
  const d = on.shownDelay.sort((a, b) => a - b)
  assert.ok(d[d.length - 1] <= 3600, `재전송 뒤 보여 준 지연 최대 ${d[d.length - 1]} ms(정상 약 3,250)`)
  assert.ok(on.p95 < 50, `오차 p95 ${on.p95}`)
  assert.equal(on.offline, 0)
  assert.equal(on.limited, 0)
})

/** 수신 모듈을 손으로 움직인다(가짜 시계 · 메시지 직접 넣기). Snapshot 차량과 마지막 발생 시각(기본 A · B, T0 − 3초). 차량은 노드 3에 정차 */
async function manualFeed(o: { last?: Record<string, number>; snapshotLagMs?: number; display?: Partial<DisplayDelayConfig> } = {}) {
  const clock = new FakeClock(T0)
  let handlers: { message(m: LiveStreamMessage): void } | null = null
  let streamSeq = 0
  let streamId = 's1'
  let snapLast: Record<string, number> = o.last ?? { A: T0 - 3000, B: T0 - 3000 }
  const snapshot = (): LiveSnapshot => ({
    type: 'snapshot', streamId, streamSeq, serverTime: clock.now() - (o.snapshotLagMs ?? 0),
    vehicles: Object.entries(snapLast).map(([id, last]) => ({ deviceId: id, seq: 1, lastEventTime: last, events: [{ eventId: `${id}|s`, deviceId: id, seq: 1, eventTime: last, source: 'SIDEA', kind: 'status', curNode: 3, nextNode: 3, remainMm: null, speedMmS: 0, destNode: null } as LiveWireEvent] })),
  })
  const transport: LiveTransport = { open: (h) => ((handlers = h), { close() {} }), snapshot: () => Promise.resolve(snapshot()) }
  const feed = new LiveFeed(map, transport, { clock, display: { mode: 'auto', ...o.display } })
  feed.start()
  await flush()
  const seqs: Record<string, number> = {}
  for (const id of Object.keys(snapLast)) seqs[id] = 1
  const send = (id: string, t: number, seq = (seqs[id] = (seqs[id] ?? 0) + 1), serverTime = clock.now()) =>
    handlers!.message({ type: 'delta', streamId, streamSeq: ++streamSeq, serverTime, events: [{ eventId: `${id}|e|${seq}`, deviceId: id, seq, eventTime: t, source: 'SIDEA', kind: 'heard' } as LiveWireEvent] })
  const restart = async (newLast: number | Record<string, number>) => {
    // 서버 재시작: 새 streamId · 순번 처음부터 · Snapshot의 마지막 발생 시각은 서버가 아는 값(빈 객체 = 빈 상태로 다시 뜸)
    streamId = 's2'
    streamSeq = 0
    snapLast = typeof newLast === 'number' ? Object.fromEntries(Object.keys(snapLast).map((k) => [k, newLast])) : newLast
    for (const k of Object.keys(seqs)) delete seqs[k]
    for (const id of Object.keys(snapLast)) seqs[id] = 1
    handlers!.message({ type: 'heartbeat', streamId, streamSeq: 0, serverTime: clock.now() })
    await flush()
  }
  /** 같은 스트림에서 서버가 다시 맞추라고 함 → 새 Snapshot */
  const resync = async () => {
    handlers!.message({ type: 'resync-required', streamId, reason: 'test' })
    await flush()
  }
  return { feed, clock, send, restart, resync, count: () => feed.display.observedCount }
}

await test('결함 ①: 지연 표본 규칙 — 새 이벤트 · 같은 시각의 다른 이벤트 · 2초 안의 정상 순서 바뀜은 넣고, 그보다 오래된 재전송 · 중복은 뺀다(차량별 독립)', async () => {
  const m = await manualFeed()
  const c0 = m.count()
  m.send('A', T0 - 2000) // 새 이벤트
  assert.equal(m.count(), c0 + 1, '새 이벤트')
  m.send('A', T0 - 2000) // 같은 시각, 다른 이벤트(다른 seq)
  assert.equal(m.count(), c0 + 2, '같은 시각의 다른 이벤트')
  m.send('A', T0 - 3500) // 최근 발생보다 1.5초 이른 정상 순서 바뀜(파일 사이)
  assert.equal(m.count(), c0 + 3, '2초 안의 순서 바뀜')
  m.send('A', T0 - 60_000) // 옛 이벤트 재전송
  assert.equal(m.count(), c0 + 3, '오래된 재전송은 빼야 함')
  const dup = m.feed.stats.duplicateEvents
  m.send('A', T0 - 1000, 2) // 이미 받은 seq(중복)
  assert.equal(m.feed.stats.duplicateEvents, dup + 1)
  assert.equal(m.count(), c0 + 3, '중복')
  m.send('B', T0 - 2900) // 다른 차량은 A의 기준과 무관
  assert.equal(m.count(), c0 + 4, '차량 B 새 이벤트')
  m.send('B', T0 - 20_000)
  assert.equal(m.count(), c0 + 4, '차량 B 재전송')
})

await test('결함 ①: Snapshot · 서버 재시작 뒤에는 Snapshot의 마지막 발생 시각이 기준 — 그보다 오래된 재전송은 새 연결에서도 빼고, 새 이벤트는 넣는다', async () => {
  const m = await manualFeed()
  m.clock.advance(5000)
  await m.restart(T0 + 4000) // 서버가 T0 + 4초까지 받은 상태로 다시 뜸
  assert.equal(m.feed.stats.snapshots, 2)
  const c0 = m.count()
  m.send('A', T0 - 30_000) // 재시작 뒤 옛 줄 재전송(새 연결이라 seq는 새것)
  assert.equal(m.count(), c0, '재연결 뒤 옛 재전송')
  m.send('A', T0 + 4500)
  assert.equal(m.count(), c0 + 1, '재연결 뒤 새 이벤트')
})

await test('리뷰 반영(중대-1): 모든 차량이 오래 조용한 Snapshot 뒤 옛 재전송만 와도, 잠깐(1초) 보류한 뒤 D = 상한으로 마지막 위치를 무수신으로 보여 준다', async () => {
  const m = await manualFeed({ last: { A: T0 - 60_000, B: T0 - 60_000 } })
  assert.equal(m.feed.positionsAt(m.feed.serverNow()).length, 0, '보류 중')
  m.send('A', T0 - 59_000) // 옛 재전송
  m.clock.advance(1100)
  const ps = m.feed.positionsAt(m.feed.serverNow())
  assert.equal(ps.length, 2, '보류 뒤 위치')
  assert.ok(ps.every((p) => p.state === 'offline'), '오래 조용한 차량은 무수신')
  assert.ok(Math.abs(m.feed.serverNow() - ps[0].at - 5000) < 1, `보여 준 지연 ${m.feed.serverNow() - ps[0].at}`)
  assert.ok(Number.isNaN(m.feed.displayDelayMs), '첫 추정 전 D는 추정 중(NaN)')
})

await test('리뷰 반영(중대-2): 서버가 빈 상태로 다시 뜬 뒤(Snapshot에 차량 없음) 오는 재전송은 표본에서 빼고, 상한 안 지연의 새 이벤트부터 넣는다', async () => {
  const m = await manualFeed()
  m.clock.advance(5000)
  await m.restart({}) // 빈 상태
  const c0 = m.count()
  for (let i = 0; i < 5; i++) m.send('A', T0 - 60_000 + i * 200) // 재전송(시각순으로 커짐 — 기준 없이 들어오면 전부 표본이 되던 경우)
  assert.equal(m.count(), c0, '기준 없는 차량의 옛 재전송')
  m.send('A', m.clock.now() - 3000) // 새 이벤트(지연 3초)
  assert.equal(m.count(), c0 + 1, '새 이벤트')
  m.send('A', T0 - 50_000) // 그 뒤 옛 재전송은 순서 규칙으로 뺀다
  assert.equal(m.count(), c0 + 1, '새 이벤트 뒤 재전송')
})

await test('리뷰 반영(경미-3): Snapshot 임시 추정이 크게 나와도(정차 차량) 실제 표본이 오면 바로 줄인다 — 화면 시각은 앞으로만', async () => {
  const m = await manualFeed({ last: { A: T0 - 3000, B: T0 - 4500 } }) // B는 1.5초 더 조용 → 임시 추정 p95 ≈ 4.5초 + 여유
  const p1 = m.feed.positionsAt(m.feed.serverNow())
  const d1 = m.feed.displayDelayMs
  assert.ok(d1 >= 4600 && d1 <= 4800, `임시 추정 ${d1}`)
  m.clock.advance(200)
  for (let i = 0; i < 20; i++) m.send(i % 2 ? 'A' : 'B', m.clock.now() - 3000) // 실제 지연 3초
  m.clock.advance(1000) // 임시 추정 뒤 첫 실제 계산은 표본을 1초 모은 뒤
  m.send('A', m.clock.now() - 3000)
  const p2 = m.feed.positionsAt(m.feed.serverNow())
  const d2 = m.feed.displayDelayMs
  assert.ok(d2 >= 3200 && d2 <= 3400, `실제 표본 뒤 ${d2}`)
  assert.ok(p2[0].at >= p1[0].at, '화면 시각이 뒤로 감')
})

await test('리뷰 반영(경미-6): 메시지가 늦게 처리돼도(백그라운드 탭) 서버 시각 추정이 뒤로 끌려가지 않아 화면 시각이 뒤로 가지 않는다', async () => {
  const m = await manualFeed()
  m.clock.advance(1000)
  m.send('A', m.clock.now() - 3000)
  const before = m.feed.positionsAt(m.feed.serverNow())[0].at
  const nowBefore = m.feed.serverNow()
  m.clock.advance(3000)
  m.send('A', m.clock.now() - 6000, undefined, m.clock.now() - 3000) // 3초 전에 서버가 보낸 메시지를 지금 처리
  assert.ok(m.feed.serverNow() >= nowBefore + 2999, '서버 시각 추정이 뒤로 끌려감')
  const after = m.feed.positionsAt(m.feed.serverNow())[0].at
  assert.ok(after >= before, `화면 시각 ${before} → ${after}`)
})

await test('리뷰 반영(2차 경미-1): 같은 스트림의 다시 맞춤에서 Snapshot이 늦게 도착해도(전달 0.4초) 서버 시각 · 화면 시각이 뒤로 가지 않는다', async () => {
  const m = await manualFeed({ snapshotLagMs: 400 })
  for (let i = 0; i < 15; i++) {
    m.clock.advance(200)
    m.send(i % 2 ? 'A' : 'B', m.clock.now() - 3000)
  }
  m.clock.advance(1000)
  const before = m.feed.positionsAt(m.feed.serverNow())[0].at
  const nowBefore = m.feed.serverNow()
  await m.resync()
  assert.equal(m.feed.stats.snapshots, 2)
  assert.ok(m.feed.serverNow() >= nowBefore, `서버 시각 추정 ${nowBefore} → ${m.feed.serverNow()}`)
  const after = m.feed.positionsAt(m.feed.serverNow())[0].at
  assert.ok(after >= before, `화면 시각 ${before} → ${after}`)
})

await test('결함 ④: 처음 연결 — Snapshot 직후 곧바로 위치를 보이고, 수집 지연 3초에서도 처음부터 예측 상한에 걸리지 않는다', async () => {
  // Snapshot에 차량이 있도록 시작을 늦춘다(지연 3초라 T0 + 3초부터 서버에 차량이 생김)
  const on = await replay({ kind: 'fixed', ms: 3000 }, 'auto', { start: T0 + 8000 })
  assert.ok(on.firstPositionMs !== null && on.firstPositionMs <= 300, `첫 위치까지 ${on.firstPositionMs} ms`)
  assert.equal(on.startupLimited, 0, `처음 3초 예측 상한 ${on.startupLimited}/${on.startupMoving}`)
})

await test('결함 ④: 수집 지연이 거의 없으면 처음부터 불필요하게 늦추지 않는다(보여 준 지연 ≤ 0.6초)', async () => {
  const on = await replay({ kind: 'none' }, 'auto', { start: T0 + 8000, from: T0 + 8000 })
  const d = on.shownDelay.sort((a, b) => a - b)
  assert.ok(d[d.length - 1] <= 600, `보여 준 지연 최대 ${d[d.length - 1]} ms`)
  assert.equal(on.startupLimited, 0)
})

await test('결함 ④ 비교: 처음 연결 방식 A(Snapshot으로 첫 추정) · B(첫 표본까지 보류) · C(기본 1.5초) · 이전(하한 0)', async () => {
  const cases: [string, DelayModel, ReplayOptions][] = [
    ['지연 없음', { kind: 'none' }, {}],
    ['고정 0.5초', { kind: 'fixed', ms: 500 }, {}],
    ['1초 묶음', { kind: 'flush', periodMs: 1000, seed: 1 }, {}],
    ['고정 3초', { kind: 'fixed', ms: 3000 }, {}],
    ['고정 3초 · 시계 +30초', { kind: 'fixed', ms: 3000 }, { clockSkewMs: 30_000 }],
    ['고정 3초 · 시작 1초 뒤 다시 맞춤', { kind: 'fixed', ms: 3000 }, { resyncAt: T0 + 9000 }],
  ]
  const rows: Record<string, unknown>[] = []
  const pick: Record<string, { limited: number; first: number; back: number; early: number }> = {}
  for (const startup of ['snapshot', 'hold', 'default', 'min'] as const)
    for (const [name, delay, o] of cases) {
      const r = await replay(delay, 'auto', { ...o, start: T0 + 8000, from: T0 + 8000, display: { startup } })
      const early = r.shownDelay.slice(0, 30) // 처음 3초
      const row = { startup, case: name, firstMs: r.firstPositionMs, startupLimited: `${r.startupLimited}/${r.startupMoving}`, shownEarlyMax: Math.max(...early), shownSteady: r.shownDelay[r.shownDelay.length - 1], backwards: r.backwards, maxFreezeMs: r.maxFreezeMs, offline: r.offline }
      rows.push(row)
      const k = startup
      pick[k] ??= { limited: 0, first: 0, back: 0, early: 0 }
      pick[k].limited += r.startupLimited
      pick[k].first = Math.max(pick[k].first, r.firstPositionMs ?? 99_999)
      pick[k].back += r.backwards // 같은 스트림의 다시 맞춤에서도 뒤로 가지 않아야 한다(2차 리뷰 반영)
    }
  if (process.env.SHOW_STARTUP) console.table(rows)
  // 고른 방식(snapshot = 기본값): 처음 예측 상한 0 · 첫 위치 0.3초 안 · 화면 시각 역행 0. 이전 방식(min)은 처음에 상한에 걸렸다(수정 전 재현)
  assert.equal(pick.snapshot.limited, 0)
  assert.ok(pick.snapshot.first <= 300, `snapshot 첫 위치 최대 ${pick.snapshot.first} ms`)
  assert.equal(pick.snapshot.back, 0)
  assert.ok(pick.min.limited > 0, `이전 방식(min)도 처음 상한이 없으면 이 비교가 의미 없다: ${pick.min.limited}`)
})

// ---------------------------------------------------------------- D 상한(5초) 동작 — 정책은 그대로 두고 관찰만 한다
const longInputs = FIRST.map((f, i) => vehicle(`OHT-D00${i}`, f, 115_000))
/**
 * 발생 시각 구간별 수집 지연 — 실제 경로처럼 차량별 선입선출(FIFO): 앞 이벤트보다 먼저 도착하지 않는다.
 * 지연이 줄어드는 구간에서는 밀린 이벤트가 한꺼번에 도착한다(막혔다 풀림)
 */
const lagSchedule = (label: string, spans: [number, number, number][], base = 3000): DelayModel => {
  const last = new Map<number, number>()
  return {
    kind: 'custom',
    label,
    arrival: (e, i, vi) => {
      if (i === 0) last.set(vi, -Infinity)
      let r = e.eventTime + base
      for (const [from, to, ms] of spans) if (e.eventTime >= T0 + from && e.eventTime < T0 + to) r = e.eventTime + ms
      r = Math.max(r, last.get(vi) ?? -Infinity)
      last.set(vi, r)
      return r
    },
  }
}
async function capRun(label: string, delay: DelayModel) {
  const r = await replay(delay, 'auto', { inputs: longInputs, end: T0 + 112_000, from: T0 + 8000 })
  if (process.env.SHOW_CAP) console.log(label, `상한 표본 ${Math.round(r.limited * r.samples)}/${r.samples}`, JSON.stringify(r.timeline.filter((x) => x[0] % 4 === 0).map(([t, d, lim, off]) => `${t}s:D${d}${lim ? `/상한${lim}` : ''}${off ? `/무수신${off}` : ''}`)))
  return r
}

await test('D 상한: 순간 5초 초과(4초) · 지속 5초 초과(30초) · 회복 — 화면 시각은 뒤로 가지 않고 무수신 · 다른 갈래 없음, 회복 뒤 D가 정상으로 돌아온다', async () => {
  const normal = await capRun('정상 3초', lagSchedule('정상', []))
  const spike = await capRun('순간 7초(20~24초)', lagSchedule('순간', [[20_000, 24_000, 7000]]))
  const sustained = await capRun('지속 7초(20~50초)', lagSchedule('지속', [[20_000, 50_000, 7000]]))
  for (const [name, r] of [['정상', normal], ['순간', spike], ['지속', sustained]] as const) {
    assert.equal(r.backwards, 0, `${name}: 화면 시각 역행`)
    assert.equal(r.offline, 0, `${name}: 무수신`)
    assert.equal(r.wrong, 0, `${name}: 다른 갈래`)
  }
  // 위치를 보여 준 시각만(첫 추정 전 보류 중에는 D가 '추정 중' = NaN)
  const maxD = (r: typeof normal) => Math.max(...r.timeline.filter((x) => x[4] > 0 && Number.isFinite(x[1])).map((x) => x[1]))
  const endD = (r: typeof normal) => r.timeline[r.timeline.length - 1][1]
  assert.ok(maxD(normal) <= 3600, `정상 D 최대 ${maxD(normal)}`)
  assert.ok(maxD(sustained) >= 4900 && maxD(sustained) <= 5000, `지속: D가 상한(5초)에 닿고 넘지 않음 — 최대 ${maxD(sustained)}`)
  assert.ok(sustained.limited > 0, '지속: 상한을 넘는 지연 동안은 예측 상한에 걸린다(정책상 예상)')
  assert.ok(endD(sustained) <= 3600 && endD(spike) <= 3600, `회복 뒤 D — 지속 ${endD(sustained)} · 순간 ${endD(spike)}`)
})

await test('화면이 위치를 묻지 않아도(지도가 가려짐) 대기열은 D 분량만 남는다', async () => {
  const server = new ReplayServer(inputs, { policy: NO_REDUCTION, delay: { kind: 'fixed', ms: 3000 }, linkLength })
  let maxQueued = 0
  let feed: LiveFeed | null = null
  await driveReplay({
    server,
    makeFeed: (transport, clock) => (feed = new LiveFeed(map, transport, { clock, display: { mode: 'auto' } })),
    start: T0 + 2000,
    end: T0 + 36_000,
    stepMs: 100,
    onStep() {
      maxQueued = Math.max(maxQueued, feed!.delayedEvents)
    },
  })
  // 차량 3대 × 초당 약 27건 × (D 약 3.3초 + 묶음) — 30초 분량(약 2,400건)이 쌓이면 안 된다
  assert.ok(maxQueued > 0 && maxQueued < 450, `최대 대기 ${maxQueued}건`)
})

await test('무수신 판정 한 시각: 상세의 오래됨(stale)과 지도의 무수신(offline)이 보여 주는 시각(서버 − D) 기준으로 같은 순간에 바뀐다', async () => {
  const m = await manualFeed({ last: { A: T0, B: T0 }, display: { mode: 'fixed', fixedMs: 3000 } })
  const at = (serverMs: number) => {
    m.clock.advance(T0 + serverMs - m.feed.serverNow())
    const ps = m.feed.positionsAt(m.feed.serverNow())
    const a = ps.find((p) => p.vehicleId === 'A')!
    return { offline: a.state === 'offline', stale: m.feed.vehicleStatus('A')!.stale, shownLag: m.feed.serverNow() - m.feed.displayedAt }
  }
  const early = at(1000)
  assert.equal(m.feed.displayDelayMs, 3000)
  assert.ok(Math.abs(early.shownLag - 3000) < 1, `보여 주는 시각 = 서버 − D (${early.shownLag})`)
  assert.deepEqual([early.offline, early.stale], [false, false])
  // 서버 시각으로는 마지막 로그 뒤 10초를 넘었지만 화면은 3초 전(7초 뒤)을 보여 준다 — 예전에는 상세만 먼저 '오래됨'이었다
  const mid = at(10_500)
  assert.deepEqual([mid.offline, mid.stale], [false, false], '서버 기준만 넘음: 둘 다 아직 아님')
  const late = at(13_200)
  assert.deepEqual([late.offline, late.stale], [true, true], '보여 주는 시각 기준으로 넘음: 둘 다')
  assert.equal(m.feed.staleVehicles().length, 2)
})

await test('무수신 판정 한 시각: 대기열에만 있는(아직 안 보인) 새 이벤트로는 오래됨을 풀지 않는다 — 지도가 무수신인 동안 상세도 오래됨', async () => {
  const m = await manualFeed({ last: { A: T0, B: T0 }, display: { mode: 'fixed', fixedMs: 3000 } })
  // A만 조용하다. B가 1초마다 보내 연결을 살려 둔다(조용한 스트림은 끊김으로 보고 다시 연결한다)
  for (let k = 1; k <= 13; k++) {
    m.clock.advance(1000)
    m.send('B', T0 + k * 1000 - 500)
    m.feed.positionsAt(m.feed.serverNow())
  }
  m.clock.advance(500)
  assert.equal(m.feed.state, 'live', '연결 유지')
  m.send('A', T0 + 13_000) // 13초 조용하다 다시 보냄(도착 지연 0.5초) — 화면 시각(T0 + 10.5초)보다 새로워 대기열에 남는다
  const a = m.feed.positionsAt(m.feed.serverNow()).find((p) => p.vehicleId === 'A')!
  assert.equal(a.state, 'offline', '지도: 보여 주는 시각에는 아직 무수신')
  assert.equal(m.feed.vehicleStatus('A')!.stale, true, '상세도 오래됨(대기열 이벤트로 먼저 풀리면 안 됨)')
  assert.equal(m.feed.vehicleStatus('A')!.lastEventTime, T0 + 13_000, '마지막 로그 수신은 받은 그대로')
  for (let k = 0; k < 3; k++) {
    m.clock.advance(1000)
    m.send('B', T0 + 14_000 + k * 1000)
  }
  const a2 = m.feed.positionsAt(m.feed.serverNow()).find((p) => p.vehicleId === 'A')!
  assert.deepEqual([a2.state === 'offline', m.feed.vehicleStatus('A')!.stale], [false, false], '이벤트가 화면에 나오면 둘 다 풀림')
})

await test('표시 지연 값: 고정 모드라도 첫 Snapshot 전에는 추정 중(NaN), 맞춘 뒤 고정값', async () => {
  const clock = new FakeClock(T0)
  const transport: LiveTransport = { open: () => ({ close() {} }), snapshot: () => new Promise(() => {}) }
  const f = new LiveFeed(map, transport, { clock, display: { mode: 'fixed', fixedMs: 3000 } })
  f.start()
  await flush()
  assert.ok(Number.isNaN(f.displayDelayMs), `첫 Snapshot 전 ${f.displayDelayMs}`)
  f.stop()
  const m = await manualFeed({ display: { mode: 'fixed', fixedMs: 3000 } })
  m.feed.positionsAt(m.feed.serverNow())
  assert.equal(m.feed.displayDelayMs, 3000)
})

await test('무수신 판정 한 시각: 표시 지연을 끄면 보여 주는 시각 = 서버 시각(예전과 같음)', async () => {
  const m = await manualFeed({ last: { A: T0, B: T0 }, display: { mode: 'off' } })
  m.clock.advance(10_500)
  const a = m.feed.positionsAt(m.feed.serverNow()).find((p) => p.vehicleId === 'A')!
  assert.equal(m.feed.displayDelayMs, 0)
  assert.ok(Math.abs(m.feed.displayedAt - m.feed.serverNow()) < 1)
  assert.deepEqual([a.state === 'offline', m.feed.vehicleStatus('A')!.stale], [true, true])
})

await test('세션: 실제 출처는 표시 지연 자동, 가짜 출처는 끔, 출처 · 옵션으로 바꿀 수 있다', () => {
  const transport: LiveTransport = { open: () => ({ close() {} }), snapshot: () => new Promise(() => {}) }
  const src = (extra: Partial<LiveSource>): LiveSource => ({ key: 'k', create: () => ({ transport }), ...extra })
  const clock = new FakeClock(T0)
  const mode = (s: LiveSource, display?: { mode: 'off' | 'auto' | 'fixed' }) => {
    const session = new LiveSession('k', map, s, { clock, display })
    const m = session.feed.display.config.mode
    session.close()
    return m
  }
  assert.equal(mode(src({})), 'auto')
  assert.equal(mode(src({ mock: true })), 'off')
  assert.equal(mode(src({ display: { mode: 'fixed' } })), 'fixed')
  assert.equal(mode(src({}), { mode: 'off' }), 'off')
})

console.log(`\n${passed} passed`)
