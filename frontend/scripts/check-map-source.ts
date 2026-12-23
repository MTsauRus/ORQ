// DSH-514 4단계 저장된 로그 출처(조회 API 어댑터) 검사 — 지어낸 맵 · 지어낸 응답(가짜 fetch). 실행: npm run test:map
// 응답 행 → 위치 이벤트 변환 · 최신순 → 시각순 · 같은 시각 순서 · 커서 · 페이지 경계 중복 · 커서 반복 · 취소 · 상한 · 빈 응답 · 잘못된 data ·
// API 오류 · 계약 위반 · 두 출처(로그 파일 순서 / 조회 API) 결과 일치 · 범위 확인.
import assert from 'node:assert/strict'

import { POSITION_QUERIES, SEARCH_PATH, STORED_LIMITS, checkStoredQuery, createStoredSource, fetchStoredEvents, type StoredQuery } from '../src/map/position/apiSource.ts'
import { createDevSource } from '../src/map/position/devSource.ts'
import { positionsAt } from '../src/map/position/estimator.ts'
import { normalizeRecord, sortAndDedupe, toEvent, type PositionEvent, type RawRecord } from '../src/map/position/normalize.ts'
import { buildTimelines } from '../src/map/position/timeline.ts'
import { indexRailMap } from '../src/map/railMapIndex.ts'
import { parseRailMap } from '../src/map/validate.ts'

let passed = 0
async function check(name: string, fn: () => Promise<void> | void) {
  await fn()
  passed++
  console.log(`ok - ${name}`)
}

// 지어낸 맵: 1 → 2 → 3 → 4 직선(각 1m)
const NODES: [number, number][] = [
  [1, 0],
  [2, 1000],
  [3, 2000],
  [4, 3000],
]
const index = indexRailMap(
  parseRailMap({
    schemaVersion: 1,
    unit: 'mm',
    source: { format: 'test', converter: 'test@1', fileName: 'test.xlsx', fileBytes: 1, modifiedAt: '2030-01-01T00:00:00Z', sha256: '0', loadedAt: '2030-01-01T00:00:00Z' },
    bounds: { minX: 0, minY: 0, maxX: 3000, maxY: 0 },
    idRules: { node: 'test', link: 'test' },
    nodes: NODES.map(([id, x]) => ({ id, name: `n${id}`, x, y: 0, zcu: null, zcuRole: 'none' })),
    links: [
      { id: 101, name: 'l101', from: 1, to: 2, bay: 'B', length: 1000, curve: false },
      { id: 102, name: 'l102', from: 2, to: 3, bay: 'B', length: 1000, curve: false },
      { id: 103, name: 'l103', from: 3, to: 4, bay: 'B', length: 1000, curve: false },
    ],
    bays: [{ id: 'B', kind: 'intrabay', neighbors: [], bounds: { minX: 0, minY: 0, maxX: 3000, maxY: 0 } }],
    equipment: [],
    ports: [],
    zcus: [],
    vehicleTypes: [],
    assumptions: [],
    warnings: [],
  }),
)

const T0 = Date.parse('2030-01-01T00:00:00Z')
const iso = (ms: number) => new Date(T0 + ms).toISOString()
const Q: StoredQuery = { deviceIds: ['V-1', 'V-2'], from: T0, to: T0 + 60_000 }

/** 지어낸 저장 행(파일 하나 안에서 offset이 커질수록 나중 기록) */
type Row = { deviceId: string; source: string; offset: number; logType: string; eventTime: string; eventGroup: string; eventName: string; dataJson: Record<string, unknown> | null }
let off = 0
function row(deviceId: string, ms: number, grp: string, ev: string, data: Record<string, unknown> | null, logType = 'SIDEA'): Row {
  off += 100
  return { deviceId, source: `run/${deviceId}/SideLogger/${logType}_20300101_00.jsonl`, offset: off, logType, eventTime: iso(ms), eventGroup: grp, eventName: ev, dataJson: data }
}
const status = (v: string, ms: number, cur: number, next: number, remain: number) => row(v, ms, 'COM', 'UNIT_REPORT', { at_point: cur, ahead_point: next, goal_point: 4, vel: 1000, gap_mm: remain })
const through = (v: string, ms: number, link: number, from: number, to: number) => row(v, ms, 'MOT', 'GATE_CHECK', { gate: 'through', edge_id: link, src_point: from, dst_point: to })
const arrival = (v: string, ms: number, node: number) => row(v, ms, 'MOT', 'REACHED', { node })

/** 파일에 쓰인 순서 그대로의 행(시각 오름차순, 같은 시각은 offset 순) */
function sampleRows(): Row[] {
  off = 0
  return [
    status('V-1', 1000, 1, 2, 1000),
    row('V-1', 1500, 'MOT', 'MOVE_ORDER', { src_point: 1, dst_point: 4, halt_point: 4 }),
    row('V-1', 1500, 'MOT', 'ROUTE_PLAN', { path: [1, 2, 3, 4] }),
    status('V-1', 2000, 1, 2, 500),
    // 같은 밀리초: 통과 → 도착(순서가 바뀌면 타임라인이 달라진다)
    through('V-1', 3000, 101, 1, 2),
    arrival('V-1', 3000, 2),
    status('V-1', 4000, 2, 3, 1000),
    status('V-2', 1000, 3, 4, 1000),
    row('V-2', 2000, 'COM', 'LINK_STATE', { signal_db: -50 }), // 위치와 관계없는 줄
    row('V-2', 2500, 'MOT', 'HALT', { phase: 'start', reason: 'obstacle' }, 'MAIN_A'),
    row('V-2', 3500, 'MOT', 'HALT', { phase: 'end', reason: 'obstacle' }, 'MAIN_A'),
    status('V-2', 5000, 3, 4, 200),
  ]
}

/** 조회 API 흉내: 요청 묶음(logTypes · data 조건)으로 거르고 최신순(시각 · source · offset 내림차순)으로 limit씩, 커서 = 다음 시작 위치 */
function fakeApi(rows: Row[], o: { overlap?: boolean; repeatCursor?: boolean; stall?: boolean; failAt?: number; status?: number; throwAt?: number } = {}) {
  const calls: Record<string, unknown>[] = []
  const fetchImpl = (async (url: string, init: RequestInit) => {
    assert.equal(url, SEARCH_PATH)
    assert.equal(init.method, 'POST')
    const body = JSON.parse(String(init.body)) as { deviceIds: string[]; logTypes: string[]; dataConditions?: { path: string; value: string }[]; limit: number; cursor?: string; from: string; to: string }
    calls.push(body)
    if (o.throwAt === calls.length) throw new TypeError('network down')
    if (o.failAt === calls.length) return new Response(JSON.stringify({ error: 'bad_query', message: 'search window must be positive' }), { status: o.status ?? 400 })
    const hit = rows
      .filter((r) => body.deviceIds.includes(r.deviceId) && body.logTypes.includes(r.logType))
      .filter((r) => !body.dataConditions || body.dataConditions.every((c) => r.dataJson?.[c.path] === c.value))
      .filter((r) => Date.parse(r.eventTime) >= Date.parse(body.from) && Date.parse(r.eventTime) < Date.parse(body.to))
      .sort((a, b) => Date.parse(b.eventTime) - Date.parse(a.eventTime) || (a.source < b.source ? 1 : a.source > b.source ? -1 : 0) || b.offset - a.offset)
    const start = body.cursor ? Number(body.cursor) : 0
    const end = start + body.limit
    const items = o.stall && start > 0 ? [] : hit.slice(o.overlap && start > 0 ? start - 1 : start, end)
    const nextCursor = end < hit.length ? (o.repeatCursor ? String(body.limit) : String(end)) : null
    return new Response(JSON.stringify({ from: body.from, to: body.to, limit: body.limit, count: items.length, items, nextCursor }), { status: 200 })
  }) as unknown as typeof fetch
  return { fetchImpl, calls }
}

/** 개발 로더 경로 흉내: 같은 행을 파일 순서(시각 · 파일 · offset)대로 읽어 입력 순서를 매긴다 */
function devEvents(rows: Row[]): PositionEvent[] {
  const sorted = [...rows].sort((a, b) => Date.parse(a.eventTime) - Date.parse(b.eventTime) || (a.source < b.source ? -1 : a.source > b.source ? 1 : 0) || a.offset - b.offset)
  const out: PositionEvent[] = []
  let seq = 0
  for (const r of sorted) {
    const rec: RawRecord = { vehicleId: r.deviceId, logType: r.logType, time: r.eventTime, grp: r.eventGroup, ev: r.eventName, data: r.dataJson }
    const n = normalizeRecord(rec)
    if (!n.ok || !n.body) continue
    out.push(toEvent(rec, n.body, ++seq)!)
  }
  return sortAndDedupe(out).events
}
const strip = (es: PositionEvent[]) => es.map(({ src: _s, seq: _q, ...rest }) => rest)
const sig = () => new AbortController().signal
const small = { ...STORED_LIMITS.request, pageSize: 2 }

await check('조회 묶음: SIDEA 전체 + MAIN_A는 phase 조건으로 일시정지만(서버 필터), SIDEB는 받지 않음', async () => {
  const { fetchImpl, calls } = fakeApi(sampleRows())
  const r = await fetchStoredEvents(Q, { signal: sig(), fetch: fetchImpl })
  assert.equal(r.outcome, 'complete')
  assert.deepEqual(
    calls.map((c) => [c.logTypes, c.dataConditions ?? null]),
    POSITION_QUERIES.map((p) => [p.logTypes, p.dataConditions ?? null]),
  )
  assert.ok(calls.every((c) => (c.deviceIds as string[]).join() === 'V-1,V-2' && c.from === iso(0) && c.to === iso(60_000)))
  assert.equal(r.events.filter((e) => e.k === 'pause').length, 2)
})

await check('응답 행 → 위치 이벤트: 최신순으로 와도 시각순, 같은 밀리초는 파일 안 순서(통과 → 도착), 관계없는 줄은 버림', async () => {
  const rows = sampleRows()
  const { fetchImpl } = fakeApi(rows)
  const r = await fetchStoredEvents(Q, { signal: sig(), fetch: fetchImpl, limits: small })
  assert.equal(r.outcome, 'complete')
  for (let i = 1; i < r.events.length; i++) assert.ok(r.events[i - 1].t <= r.events[i].t)
  const same = r.events.filter((e) => e.v === 'V-1' && e.t === T0 + 3000).map((e) => e.k)
  assert.deepEqual(same, ['through', 'arrival'])
  assert.equal(r.stats.rows, rows.length)
  assert.equal(r.events.length, rows.length - 1) // LINK_STATE 하나 제외
})

await check('두 출처 결과 일치: 같은 행을 파일 순서로 읽은 결과와 조회 API(작은 페이지 · 최신순) 결과의 이벤트 · 타임라인 · 위치가 같다', async () => {
  const rows = sampleRows()
  const a = devEvents(rows)
  for (const pageSize of [1, 2, 3, 5, 500]) {
    const { fetchImpl } = fakeApi(rows)
    const b = (await fetchStoredEvents(Q, { signal: sig(), fetch: fetchImpl, limits: { ...small, pageSize } })).events
    assert.deepEqual(strip(b), strip(a), `pageSize ${pageSize}`)
    const ta = buildTimelines(index, a)
    const tb = buildTimelines(index, b)
    assert.deepEqual(JSON.stringify([...tb.timelines]), JSON.stringify([...ta.timelines]))
    for (let t = T0; t <= T0 + 6000; t += 250) assert.deepEqual(positionsAt(index, [...tb.timelines.values()], t), positionsAt(index, [...ta.timelines.values()], t))
  }
})

await check('같은 밀리초 순서를 받은 순서(최신순)대로 쓰면 결과가 달라진다 — 정렬 기준이 필요한 이유', () => {
  const rows = sampleRows()
  const reversed = devEvents(rows.map((r) => ({ ...r, offset: -r.offset })))
  const kinds = reversed.filter((e) => e.v === 'V-1' && e.t === T0 + 3000).map((e) => e.k)
  assert.deepEqual(kinds, ['arrival', 'through'])
})

await check('커서 페이지: 페이지 경계에서 같은 행이 다시 와도 한 번만 쓰고 센다', async () => {
  const rows = sampleRows()
  const { fetchImpl } = fakeApi(rows, { overlap: true })
  const r = await fetchStoredEvents(Q, { signal: sig(), fetch: fetchImpl, limits: small })
  assert.equal(r.outcome, 'complete')
  assert.ok(r.stats.pageDuplicates > 0)
  assert.equal(r.stats.rows, rows.length)
  assert.deepEqual(strip(r.events), strip(devEvents(rows)))
})

await check('커서 반복 · 진행 멈춤은 무한 요청 없이 실패로 끝나고 이벤트를 넘기지 않는다', async () => {
  const rows = sampleRows()
  const rep = fakeApi(rows, { repeatCursor: true })
  const r1 = await fetchStoredEvents(Q, { signal: sig(), fetch: rep.fetchImpl, limits: small })
  assert.equal(r1.outcome, 'failed')
  assert.match(r1.message!, /같은 다음 페이지 커서/)
  assert.ok(rep.calls.length < 10)
  assert.equal(r1.events.length, 0)
  const stall = fakeApi(rows, { stall: true })
  const r2 = await fetchStoredEvents(Q, { signal: sig(), fetch: stall.fetchImpl, limits: small })
  assert.equal(r2.outcome, 'failed')
  assert.match(r2.message!, /새 행이 없습니다/)
})

await check('취소: 받는 도중 취소하면 cancelled, 받은 일부는 넘기지 않는다', async () => {
  const ac = new AbortController()
  const { fetchImpl } = fakeApi(sampleRows())
  const r = await fetchStoredEvents(Q, {
    signal: ac.signal,
    fetch: fetchImpl,
    limits: small,
    onProgress: (p) => {
      if (p.requests === 2) ac.abort()
    },
  })
  assert.equal(r.outcome, 'cancelled')
  assert.equal(r.events.length, 0)
})

await check('상한: 요청 수 · 행 수 상한에 걸리면 partial(일부만), 이벤트를 넘기지 않는다', async () => {
  const rows = sampleRows()
  const a = await fetchStoredEvents(Q, { signal: sig(), fetch: fakeApi(rows).fetchImpl, limits: { ...small, maxRequests: 2 } })
  assert.equal(a.outcome, 'partial')
  assert.equal(a.events.length, 0)
  assert.equal(a.stats.requests, 2)
  const b = await fetchStoredEvents(Q, { signal: sig(), fetch: fakeApi(rows).fetchImpl, limits: { ...small, maxRows: 3 } })
  assert.equal(b.outcome, 'partial')
  assert.match(b.message!, /행 상한/)
})

await check('빈 응답 · 위치 이벤트 없음은 empty(재생 안 함), 사유를 구분한다', async () => {
  const none = await fetchStoredEvents(Q, { signal: sig(), fetch: fakeApi([]).fetchImpl })
  assert.equal(none.outcome, 'empty')
  assert.match(none.message!, /저장된 로그가 없습니다/)
  off = 0
  const unrelated = await fetchStoredEvents(Q, { signal: sig(), fetch: fakeApi([row('V-1', 100, 'COM', 'LINK_STATE', { signal_db: 1 })]).fetchImpl })
  assert.equal(unrelated.outcome, 'empty')
  assert.match(unrelated.message!, /위치 이벤트가 없습니다/)
})

await check('잘못된 data: 위치 이벤트의 필드가 없거나 data가 비면 이유별로 세고 나머지로 계산(개발 로더와 같은 기준)', async () => {
  const rows = sampleRows()
  rows.push(row('V-1', 4500, 'MOT', 'GATE_CHECK', { gate: 'through', src_point: 2, dst_point: 3 }))
  rows.push(row('V-1', 4600, 'MOT', 'REACHED', null))
  const r = await fetchStoredEvents(Q, { signal: sig(), fetch: fakeApi(rows).fetchImpl })
  assert.equal(r.outcome, 'complete')
  assert.deepEqual(r.stats.invalidEvents, { edge_id: 1, node: 1 })
})

await check('조회 API 오류 · 연결 실패 · 계약 위반(요청 안 한 차량 · 구간 밖 시각 · items 없음)은 failed', async () => {
  const rows = sampleRows()
  const http = await fetchStoredEvents(Q, { signal: sig(), fetch: fakeApi(rows, { failAt: 2 }).fetchImpl, limits: small })
  assert.equal(http.outcome, 'failed')
  assert.match(http.message!, /HTTP 400.*search window/)
  const net = await fetchStoredEvents(Q, { signal: sig(), fetch: fakeApi(rows, { throwAt: 1 }).fetchImpl })
  assert.equal(net.outcome, 'failed')
  assert.match(net.message!, /연결하지 못했습니다/)
  const other = await fetchStoredEvents({ ...Q, deviceIds: ['V-1'] }, { signal: sig(), fetch: (async () => new Response(JSON.stringify({ items: [status('V-2', 100, 1, 2, 1)], nextCursor: null }))) as unknown as typeof fetch })
  assert.equal(other.outcome, 'failed')
  assert.match(other.message!, /요청하지 않은 차량/)
  const late = await fetchStoredEvents(Q, { signal: sig(), fetch: (async () => new Response(JSON.stringify({ items: [status('V-1', 90_000, 1, 2, 1)], nextCursor: null }))) as unknown as typeof fetch })
  assert.match(late.message!, /구간 밖/)
  const shape = await fetchStoredEvents(Q, { signal: sig(), fetch: (async () => new Response('{"rows":[]}')) as unknown as typeof fetch })
  assert.match(shape.message!, /items가 없습니다/)
})

await check('출처 모양: 끝까지 받았을 때만 묶음을 넘기고, partial이면 한 묶음도 넘기지 않는다', async () => {
  const rows = sampleRows()
  const got: PositionEvent[] = []
  const ok = await createStoredSource(Q, { fetch: fakeApi(rows).fetchImpl }).stream(sig(), (b) => void got.push(...b))
  assert.equal(ok.outcome, 'complete')
  assert.deepEqual(strip(got), strip(devEvents(rows)))
  let batches = 0
  const part = await createStoredSource(Q, { fetch: fakeApi(rows).fetchImpl, limits: { ...small, maxRequests: 1 } }).stream(sig(), () => void batches++)
  assert.equal(part.outcome, 'partial')
  assert.equal(batches, 0)
})

await check('조회 범위 확인: 차량 수 · 구간 · 예상 행 상한, 형식, 시각 순서', () => {
  const from = T0
  assert.equal(checkStoredQuery('', from, from + 60_000).ok, false)
  const ok = checkStoredQuery('OHT-0001, OHT-0002 OHT-0001', from, from + 10 * 60_000)
  assert.ok(ok.ok && ok.query.deviceIds.length === 2 && ok.estimatedRows === 10_000)
  const many = checkStoredQuery(Array.from({ length: 11 }, (_, i) => `OHT-${i}`).join(','), from, from + 60_000)
  assert.ok(!many.ok && /10대까지/.test(many.reason))
  const long = checkStoredQuery('OHT-0001', from, from + 61 * 60_000)
  assert.ok(!long.ok && /60분까지/.test(long.reason))
  const heavy = checkStoredQuery(Array.from({ length: 10 }, (_, i) => `OHT-${i}`).join(','), from, from + 13 * 60_000)
  assert.ok(!heavy.ok && heavy.estimatedRows! > STORED_LIMITS.maxEstimatedRows && /행을 넘습니다/.test(heavy.reason))
  assert.equal(checkStoredQuery('OHT 0001;DROP', from, from + 1).ok, false)
  assert.equal(checkStoredQuery('OHT-0001', from + 1, from).ok, false)
})

await check('저장 키는 (차량, 파일, 위치): 두 차량이 같은 파일 경로 · 같은 위치를 써도 서로를 중복으로 버리지 않는다', async () => {
  off = 0
  const a = status('V-1', 1000, 1, 2, 1000)
  const b = { ...status('V-2', 1000, 3, 4, 1000), source: a.source, offset: a.offset }
  const c = { ...status('V-2', 2000, 3, 4, 500), source: a.source, offset: a.offset + 100 }
  const r = await fetchStoredEvents(Q, { signal: sig(), fetch: fakeApi([a, b, c]).fetchImpl, limits: { ...small, pageSize: 1 } })
  assert.equal(r.outcome, 'complete')
  assert.equal(r.stats.pageDuplicates, 0)
  assert.equal(r.events.length, 3)
})

await check('검색 동시 실행 한도(503)는 잠깐 뒤 같은 페이지를 다시 요청하고(요청 수에 포함), 계속 503이면 실패', async () => {
  const rows = sampleRows()
  const api = fakeApi(rows)
  let n = 0
  const flaky = (async (url: string, init: RequestInit) => (++n === 2 ? new Response('{"error":"busy","message":"too many searches"}', { status: 503 }) : api.fetchImpl(url, init))) as unknown as typeof fetch
  const r = await fetchStoredEvents(Q, { signal: sig(), fetch: flaky, limits: small })
  assert.equal(r.outcome, 'complete')
  assert.deepEqual(strip(r.events), strip(devEvents(rows)))
  const busy = (async () => new Response('{"message":"too many searches"}', { status: 503 })) as unknown as typeof fetch
  const f = await fetchStoredEvents(Q, { signal: sig(), fetch: busy })
  assert.equal(f.outcome, 'failed')
  assert.equal(f.stats.requests, 3)
  assert.match(f.message!, /HTTP 503/)
})

await check('개발 로더 출처: 응답을 다 받은 뒤 취소해도 완료로 넘기지 않는다(cancelled)', async () => {
  const lines = [JSON.stringify({ run: 'r', stats: { files: 1, lines: 2, invalidLines: 0, invalidEvents: {}, positionEvents: 2, statusThinned: 0, waitThinned: 0, duplicates: 0, ms: 1 } }), JSON.stringify(devEvents(sampleRows()).slice(0, 2))]
  const saved = globalThis.fetch
  globalThis.fetch = (async () => new Response(lines.join('\n') + '\n')) as unknown as typeof fetch
  try {
    const ac = new AbortController()
    const r = await createDevSource('r').stream(ac.signal, () => ac.abort())
    assert.equal(r.outcome, 'cancelled')
    const ok = await createDevSource('r').stream(sig(), () => {})
    assert.equal(ok.outcome, 'complete')
  } finally {
    globalThis.fetch = saved
  }
})

console.log(`\n${passed}개 통과`)
