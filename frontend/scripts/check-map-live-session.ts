// DSH-514 실시간 공통 세션(position/liveSession.ts) 검사 — 지어낸 맵 · 가짜 서버 · 가짜 시계(실제 맵 · 로그 없음). 실행: npm run test:map
// 2D · 3D가 연결 하나를 나눠 씀 · 탭 전환(코드를 받는 동안 비어 있음) · StrictMode 다시 마운트 · 유예 뒤 정리 · 페이지 종료 정리 ·
// 같은 시각 위치 공유 · 맵별 분리 · 선택 차량 공유 · 끊김 → 무수신 → 재연결 · 가짜 서버의 막다른 노드 ·
// 상세 관제 화면 동안(지도 그리기 멈춤 — 위치를 꺼내 가지 않음) 수신 · 세션 유지.
import assert from 'node:assert/strict'

import type { LiveTransport } from '../src/map/position/liveFeed.ts'
import {
  LIVE_SESSION_GRACE_MS,
  acquireLiveSession,
  activeLiveSession,
  closeAllLiveSessions,
  getSelectedLiveVehicle,
  liveMapDrawPaused,
  liveSessionCount,
  setLiveMapCovered,
  setSelectedLiveVehicle,
  subscribeSelectedLiveVehicle,
  type LiveSource,
} from '../src/map/position/liveSession.ts'
import { indexRailMap, type RailMapIndex } from '../src/map/railMapIndex.ts'
import { parseRailMap } from '../src/map/validate.ts'
import { FakeClock, MockLiveServer, MockTransport, TICK_MS, flush, ringMap } from './live-mock.ts'

let passed = 0
async function check(name: string, fn: () => Promise<void> | void) {
  closeAllLiveSessions()
  setSelectedLiveVehicle(null)
  await fn()
  closeAllLiveSessions()
  passed++
  console.log(`ok - ${name}`)
}

/** 맵 식별자만 다른 지어낸 맵(같은 고리 맵이라도 다른 맵 파일로 본다) */
function otherMap(n: number, sha: string): RailMapIndex {
  const m = ringMap(n).map
  return indexRailMap({ ...m, source: { ...m.source, sha256: sha } })
}

/** 시험용 출처: create가 불릴 때마다 가짜 서버 · 전송을 새로 만들고 기록한다 */
function harness(vehicles = 20, key = 'test') {
  const clock = new FakeClock()
  const made: { server: MockLiveServer; transport: MockTransport; disposed: number }[] = []
  const source: LiveSource = {
    key,
    create(ix) {
      const server = new MockLiveServer(ix, vehicles, 3)
      server.now = clock.now()
      for (let i = 0; i < 5; i++) server.tick()
      const transport = new MockTransport(server)
      const rec = { server, transport, disposed: 0 }
      made.push(rec)
      return { transport: transport as LiveTransport, dispose: () => void rec.disposed++ }
    },
  }
  /** 시간을 흘리며 서버 틱(가장 최근 연결에 보냄) */
  async function run(ms: number) {
    for (let t = 0; t < ms; t += TICK_MS) {
      made.at(-1)?.transport.tick()
      clock.advance(TICK_MS)
      await flush()
    }
  }
  return { clock, source, made, run, opts: { clock } }
}

await check('2D와 3D가 같은 맵 · 같은 출처면 세션 하나 — 연결 1개 · Snapshot 1회', async () => {
  const h = harness()
  const a = acquireLiveSession(ringMap(200), h.source, h.opts)
  const b = acquireLiveSession(ringMap(200), h.source, h.opts) // 맵 객체가 달라도 같은 맵 파일(식별자)이면 공유
  await flush()
  assert.equal(a.session, b.session)
  assert.equal(liveSessionCount(), 1)
  assert.equal(h.made.length, 1)
  assert.equal(h.made[0].transport.opens, 1)
  assert.equal(h.made[0].transport.snapshotRequests, 1)
  assert.equal(a.session.state, 'live')
  assert.equal(a.session.users, 2)
})

await check('탭 전환: 2D가 떠나고 3D가 코드를 받는 1초 뒤 붙어도 같은 연결 — 다시 연결 · Snapshot 없음', async () => {
  const h = harness()
  const two = acquireLiveSession(ringMap(200), h.source, h.opts)
  await h.run(2000)
  two.release()
  await h.run(1000)
  const three = acquireLiveSession(ringMap(200), h.source, h.opts)
  await h.run(1000)
  assert.equal(three.session, two.session)
  assert.equal(h.made.length, 1)
  assert.equal(h.made[0].transport.opens, 1)
  assert.equal(h.made[0].transport.snapshotRequests, 1)
  assert.equal(three.session.state, 'live')
  // 2D → 3D → 2D … 여러 번 바꿔도 그대로
  for (let i = 0; i < 5; i++) {
    const x = acquireLiveSession(ringMap(200), h.source, h.opts)
    await h.run(400)
    x.release()
  }
  assert.equal(h.made[0].transport.opens, 1)
  assert.equal(h.made[0].transport.snapshotRequests, 1)
})

await check('React StrictMode(붙고 → 떨어지고 → 같은 틱에 다시 붙음)도 연결 1개', async () => {
  const h = harness()
  const first = acquireLiveSession(ringMap(200), h.source, h.opts)
  first.release()
  first.release() // 두 번 불러도 한 번만 센다
  const second = acquireLiveSession(ringMap(200), h.source, h.opts)
  await flush()
  assert.equal(second.session, first.session)
  assert.equal(second.session.users, 1)
  assert.equal(h.made.length, 1)
  assert.equal(h.made[0].transport.opens, 1)
})

await check(`마지막 화면이 떠나면 유예 ${LIVE_SESSION_GRACE_MS / 1000}초 뒤 끊고 정리, 그 뒤 진입은 새 연결`, async () => {
  const h = harness()
  const a = acquireLiveSession(ringMap(200), h.source, h.opts)
  await flush()
  a.release()
  h.clock.advance(LIVE_SESSION_GRACE_MS - 1)
  assert.equal(liveSessionCount(), 1)
  assert.equal(a.session.isClosed, false)
  h.clock.advance(1)
  assert.equal(a.session.isClosed, true)
  assert.equal(a.session.state, 'stopped')
  assert.equal(h.made[0].disposed, 1)
  assert.equal(h.made[0].transport.connected, false)
  assert.equal(liveSessionCount(), 0)
  const b = acquireLiveSession(ringMap(200), h.source, h.opts)
  await flush()
  assert.notEqual(b.session, a.session)
  assert.equal(h.made.length, 2)
})

await check('페이지를 떠날 때(closeAllLiveSessions) 유예 없이 바로 끊음', async () => {
  const h = harness()
  const a = acquireLiveSession(ringMap(200), h.source, h.opts)
  const other = acquireLiveSession(otherMap(50, 'other'), h.source, h.opts)
  await flush()
  assert.equal(liveSessionCount(), 2)
  closeAllLiveSessions()
  assert.equal(liveSessionCount(), 0)
  assert.ok(a.session.isClosed && other.session.isClosed)
  assert.deepEqual(
    h.made.map((m) => m.disposed),
    [1, 1],
  )
  a.release() // 정리 뒤 늦은 release는 아무 일 없음
})

await check('위치: 같은 시각은 한 번만 계산해 같은 배열을 나눠 주고, 시간이 가면 차량이 움직인다', async () => {
  const h = harness(20)
  const a = acquireLiveSession(ringMap(200), h.source, h.opts)
  await h.run(1000)
  const t = a.session.feed.serverNow()
  const p1 = a.session.positions(t)
  assert.equal(a.session.positions(t), p1)
  assert.equal(p1.length, 20)
  await h.run(2000)
  const p2 = a.session.positions()
  assert.notEqual(p2, p1)
  const moved = p2.filter((p) => {
    const q = p1.find((x) => x.vehicleId === p.vehicleId)!
    return JSON.stringify(q.place) !== JSON.stringify(p.place)
  }).length
  assert.ok(moved >= 15, `움직인 차량 ${moved}/20`)
  assert.ok(p2.every((p) => p.state !== 'offline'))
})

await check('맵(식별자)이 다르면 세션 · 연결을 따로', async () => {
  const h = harness()
  const a = acquireLiveSession(ringMap(200), h.source, h.opts)
  const b = acquireLiveSession(otherMap(60, 'other'), h.source, h.opts)
  assert.notEqual(a.session, b.session)
  assert.equal(liveSessionCount(), 2)
  assert.equal(h.made.length, 2)
})

await check('선택 차량은 화면 밖 하나 — 2D에서 고르면 3D도 같은 차량, 같은 값이면 알리지 않음', () => {
  let n = 0
  const off = subscribeSelectedLiveVehicle(() => n++)
  setSelectedLiveVehicle('OHT-0003')
  assert.equal(getSelectedLiveVehicle(), 'OHT-0003')
  setSelectedLiveVehicle('OHT-0003')
  assert.equal(n, 1)
  setSelectedLiveVehicle(null)
  assert.equal(n, 2)
  off()
  setSelectedLiveVehicle('OHT-0001')
  assert.equal(n, 2)
})

await check('끊김: 위치는 그대로 두고 소식이 10초 넘게 없으면 무수신 → 다시 연결되면 Snapshot으로 맞춰 정상', async () => {
  const h = harness(20)
  const a = acquireLiveSession(ringMap(200), h.source, h.opts)
  await h.run(2000)
  assert.equal(a.session.state, 'live')
  const before = a.session.positions()
  // 서버가 응답하지 않음: 스트림은 살아 있는 척 아무것도 안 오고, 다시 연결해도 Snapshot이 실패한다
  h.made[0].transport.mute = true
  h.made[0].transport.snapshotMode = 'fail'
  await h.run(3000)
  const during = a.session.positions()
  assert.equal(during.length, before.length) // 지우지 않는다
  assert.ok(during.every((p) => p.state !== 'offline'))
  await h.run(9000)
  assert.notEqual(a.session.state, 'live') // 하트비트 끊김을 알아챔
  assert.ok(a.session.positions().every((p) => p.state === 'offline'))
  assert.equal(a.session.positions().length, before.length)
  h.made[0].transport.mute = false
  h.made[0].transport.snapshotMode = 'auto'
  await h.run(35_000) // 재연결 대기(지수, 최대 30초) 안에 다시 붙는다
  assert.equal(a.session.state, 'live')
  assert.ok(h.made[0].transport.opens >= 2)
  assert.ok(a.session.positions().every((p) => p.state !== 'offline'))
})

await check('상세 화면 40초(지도가 덮여 위치를 꺼내 가지 않음): 세션 · 연결 유지, 수신 순번 계속 증가, 유예 종료 없음, 돌아와도 다시 연결 · Snapshot 없음', async () => {
  const h = harness()
  const map = acquireLiveSession(ringMap(200), h.source, h.opts) // 지도가 붙잡은 세션(상세 화면 동안에도 마운트 그대로)
  await h.run(2000)
  const id = map.session.positions()[0].vehicleId
  setSelectedLiveVehicle(id) // 상세 화면으로(지도는 마운트 그대로 — 세션을 붙잡은 채)
  setLiveMapCovered(true)
  assert.equal(liveMapDrawPaused(), true)
  const seq0 = map.session.feed.vehicleStatus(id)!.seq
  const at0 = map.session.feed.vehicleStatus(id)!.lastEventTime
  // 그리기 멈춤 = 지도 프레임 루프가 positions()를 부르지 않는다. 상세 화면만 0.5초마다 같은 세션에서 읽는다
  const reads: number[] = []
  for (let t = 0; t < 40_000; t += 500) {
    await h.run(500)
    const s = activeLiveSession()!
    reads.push(s.feed.vehicleStatus(id)!.seq)
  }
  const s = activeLiveSession()
  assert.equal(s, map.session, '같은 세션(끊기지 않음)')
  assert.equal(s!.isClosed, false)
  assert.equal(s!.users, 1)
  assert.equal(s!.state, 'live')
  assert.ok(map.session.feed.vehicleStatus(id)!.seq > seq0, '수신 순번 증가')
  assert.ok(map.session.feed.vehicleStatus(id)!.lastEventTime > at0)
  assert.ok(reads.at(-1)! > reads[0], '상세 화면 요약도 계속 바뀜')
  assert.equal(h.made.length, 1)
  assert.equal(h.made[0].transport.opens, 1)
  assert.equal(h.made[0].transport.snapshotRequests, 1)
  // 돌아가기: 다시 그리기만 켠다(연결 · Snapshot 그대로), 다음 프레임 위치는 지금 보여 주는 시각 기준(최신 — 덮기 전 시각에 멈춰 있지 않음).
  // 이 출처는 mock이 아니라 표시 지연(auto)이 켜져 있어 보여 주는 시각은 지금 − D 이상 지금 이하(끄면 D = 0이라 지금 그대로)
  setSelectedLiveVehicle(null) // 전체 맵으로 돌아가기
  setLiveMapCovered(false)
  assert.equal(liveMapDrawPaused(), false)
  const tNow = map.session.feed.serverNow()
  const after = map.session.positions(tNow)
  const delay = map.session.feed.displayDelayMs
  assert.ok(
    after.length > 0 && after.every((p) => p.at === after[0].at && p.at <= tNow && tNow - p.at <= delay),
    `돌아온 첫 프레임 위치는 지금 보여 주는 시각 기준(at ${after[0]?.at} · 지금 ${tNow} · D ${delay})`,
  )
  await h.run(1000)
  assert.equal(h.made[0].transport.opens, 1)
  assert.equal(h.made[0].transport.snapshotRequests, 1)
  map.release()
})

await check('가짜 서버: 막다른 노드(나가는 링크 없음)에 닿아도 멈추지 않고 다른 링크에서 다시 출발', () => {
  // 고리 10노드(1 m) + 노드 1에서 빠지는 막다른 가지 1 → 100 → 101
  const nodes = [...Array.from({ length: 10 }, (_, i) => ({ id: i + 1, x: i * 1000, y: 0 })), { id: 100, x: 0, y: 1000 }, { id: 101, x: 0, y: 2000 }]
  const links = [
    ...Array.from({ length: 10 }, (_, i) => ({ id: i + 1, from: i + 1, to: ((i + 1) % 10) + 1 })),
    { id: 50, from: 1, to: 100 },
    { id: 51, from: 100, to: 101 },
  ]
  const index = indexRailMap(
    parseRailMap({
      schemaVersion: 1,
      unit: 'mm',
      source: { format: 'mock', converter: 'mock@1', fileName: 'mock.xlsx', fileBytes: 1, modifiedAt: '2030-01-01T00:00:00Z', sha256: 'dead-end', loadedAt: '2030-01-01T00:00:00Z' },
      bounds: { minX: 0, minY: 0, maxX: 9000, maxY: 2000 },
      idRules: { node: 'mock', link: 'mock' },
      nodes: nodes.map((n) => ({ ...n, name: `n${n.id}`, zcu: null, zcuRole: 'none' })),
      links: links.map((l) => ({ ...l, name: `l${l.id}`, bay: 'B', length: 1000, curve: false })),
      bays: [{ id: 'B', kind: 'intrabay', neighbors: [], bounds: { minX: 0, minY: 0, maxX: 9000, maxY: 2000 } }],
      equipment: [],
      ports: [],
      zcus: [],
      vehicleTypes: [],
      assumptions: [],
      warnings: [],
    }),
  )
  const server = new MockLiveServer(index, 8, 5)
  server.keepLog = false
  let deadEnd = 0
  const lastEvent = new Map<string, number>()
  for (let i = 0; i < 3000; i++) {
    const d = server.tick()
    for (const e of d.events) {
      if (e.kind === 'arrival' && e.node === 101) deadEnd++
      lastEvent.set(e.deviceId, e.eventTime)
    }
  }
  assert.ok(deadEnd > 0, '막다른 노드에 한 번도 닿지 않음 — 시험 맵 확인')
  // 모든 차량이 끝까지 이벤트를 보낸다(멈추지 않음 — 정차 · 도착 틱도 상태 송신이나 도착을 보낸다)
  assert.equal(lastEvent.size, 8)
  for (const t of lastEvent.values()) assert.equal(t, server.now)
})

console.log(`\n${passed}개 통과`)
