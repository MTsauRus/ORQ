// DSH-514 레일 맵 공통 캐시(map/mapApi.ts) 검사 — 지어낸 맵 · 가짜 fetch(실제 맵 · 응답 없음). 실행: npm run test:map
// 첫 요청 · 캐시 재사용(같은 결과 객체) · 동시 요청 합치기 · 실패 뒤 재시도 · 무효화 · 옛 요청이 새 캐시를 덮지 않음 ·
// 호출자 취소 분리 · 모두 떠나면 공통 요청 취소 · 경로별 분리 · no-store 유지.
import assert from 'node:assert/strict'

import { ApiError } from '../src/api.ts'
import { MapContractError, RAIL_MAP_PATH, fetchRailMap, invalidateRailMap, reloadRailMap } from '../src/map/mapApi.ts'

let passed = 0
async function check(name: string, fn: () => Promise<void> | void) {
  invalidateRailMap()
  await fn()
  passed++
  console.log(`ok - ${name}`)
}

/** 지어낸 맵: 1 → 2 직선(1m). tag로 응답마다 다른 맵을 만든다(어느 요청의 결과인지 구분) */
function fakeMap(tag: string) {
  return {
    schemaVersion: 1,
    unit: 'mm',
    source: { format: 'test', converter: 'test@1', fileName: 'test.xlsx', fileBytes: 1, modifiedAt: '2030-01-01T00:00:00Z', sha256: tag, loadedAt: '2030-01-01T00:00:00Z' },
    bounds: { minX: 0, minY: 0, maxX: 1000, maxY: 0 },
    idRules: { node: 'test', link: 'test' },
    nodes: [
      { id: 1, name: 'n1', x: 0, y: 0, zcu: null, zcuRole: 'none' },
      { id: 2, name: 'n2', x: 1000, y: 0, zcu: null, zcuRole: 'none' },
    ],
    links: [{ id: 101, name: 'l101', from: 1, to: 2, bay: 'B', length: 1000, curve: false }],
    bays: [{ id: 'B', kind: 'intrabay', neighbors: [], bounds: { minX: 0, minY: 0, maxX: 1000, maxY: 0 } }],
    equipment: [],
    ports: [],
    zcus: [],
    vehicleTypes: [],
    assumptions: [],
    warnings: [],
  }
}

/** 가짜 fetch 한 번. 시험이 응답 시점을 정한다. 실제 fetch처럼 signal이 취소되면 AbortError로 거절 */
interface Call {
  path: string
  init: RequestInit
  respond(status: number, body: unknown): void
  aborted(): boolean
}
const calls: Call[] = []
const saved = globalThis.fetch
globalThis.fetch = ((input: string | URL | Request, init: RequestInit = {}) =>
  new Promise<Response>((resolve, reject) => {
    const signal = init.signal ?? undefined
    signal?.addEventListener('abort', () => reject(new DOMException('aborted', 'AbortError')), { once: true })
    calls.push({
      path: String(input),
      init,
      aborted: () => signal?.aborted ?? false,
      respond(status, body) {
        const text = typeof body === 'string' ? body : JSON.stringify(body)
        resolve(new Response(text, { status, statusText: status === 200 ? 'OK' : 'ERR' }))
      },
    })
  })) as typeof fetch

const tick = () => new Promise<void>((r) => setTimeout(r, 0))
const live = () => new AbortController().signal

try {
  await check('첫 요청은 API를 한 번 부르고, 응답 캐시를 브라우저에 남기지 않는다(no-store)', async () => {
    calls.length = 0
    const p = fetchRailMap(live())
    assert.equal(calls.length, 1)
    assert.equal(calls[0].path, RAIL_MAP_PATH)
    assert.equal(calls[0].init.cache, 'no-store')
    calls[0].respond(200, fakeMap('a'))
    const m = await p
    assert.equal(m.map.source.sha256, 'a')
    assert.equal(m.index.nodeById.size, 2)
  })

  await check('두 번째 요청은 캐시를 쓴다 — 요청 0회, 같은 결과 객체(다시 검사 · 색인하지 않음)', async () => {
    calls.length = 0
    const p1 = fetchRailMap(live())
    calls[0].respond(200, fakeMap('a'))
    const first = await p1
    const second = await fetchRailMap(live())
    assert.equal(calls.length, 1)
    assert.equal(second, first)
    assert.equal(second.index, first.index)
  })

  await check('동시 요청 셋은 네트워크 요청 1회로 합쳐지고 모두 같은 결과를 받는다', async () => {
    calls.length = 0
    const ps = [fetchRailMap(live()), fetchRailMap(live()), fetchRailMap(live())]
    assert.equal(calls.length, 1)
    calls[0].respond(200, fakeMap('a'))
    const [a, b, c] = await Promise.all(ps)
    assert.ok(a === b && b === c)
  })

  await check('서버 오류는 기다리던 호출자 모두에게 가고 캐시에 남지 않는다 — 다시 시도하면 새로 요청해 성공', async () => {
    calls.length = 0
    const ps = [fetchRailMap(live()), fetchRailMap(live())]
    calls[0].respond(503, { error: 'MAP_UNAVAILABLE', message: '읽기 실패' })
    for (const p of ps) await assert.rejects(p, (e: unknown) => e instanceof ApiError && e.code === 'MAP_UNAVAILABLE')
    const retry = fetchRailMap(live())
    assert.equal(calls.length, 2)
    calls[1].respond(200, fakeMap('b'))
    assert.equal((await retry).map.source.sha256, 'b')
    // 성공한 뒤에는 캐시
    await fetchRailMap(live())
    assert.equal(calls.length, 2)
  })

  await check('형식이 맞지 않는 응답(JSON 아님 · 계약 위반)도 캐시에 남기지 않는다', async () => {
    calls.length = 0
    const p1 = fetchRailMap(live())
    calls[0].respond(200, 'not json')
    await assert.rejects(p1, MapContractError)
    const p2 = fetchRailMap(live())
    calls[1].respond(200, { schemaVersion: 1 })
    await assert.rejects(p2, MapContractError)
    const p3 = fetchRailMap(live())
    assert.equal(calls.length, 3)
    calls[2].respond(200, fakeMap('ok'))
    assert.equal((await p3).map.source.sha256, 'ok')
  })

  await check('무효화하면 다음 호출이 다시 요청한다(invalidateRailMap · reloadRailMap)', async () => {
    calls.length = 0
    const p1 = fetchRailMap(live())
    calls[0].respond(200, fakeMap('v1'))
    const v1 = await p1
    invalidateRailMap()
    const p2 = fetchRailMap(live())
    assert.equal(calls.length, 2)
    calls[1].respond(200, fakeMap('v2'))
    const v2 = await p2
    assert.notEqual(v2, v1)
    const p3 = reloadRailMap(live())
    assert.equal(calls.length, 3)
    calls[2].respond(200, fakeMap('v3'))
    assert.equal((await p3).map.source.sha256, 'v3')
    assert.equal((await fetchRailMap(live())).map.source.sha256, 'v3')
    assert.equal(calls.length, 3)
  })

  await check('갱신 중 늦게 끝난 옛 요청은 새 캐시를 덮지 않는다(성공 · 실패 둘 다)', async () => {
    calls.length = 0
    const old = fetchRailMap(live())
    invalidateRailMap()
    const fresh = fetchRailMap(live())
    assert.equal(calls.length, 2)
    calls[1].respond(200, fakeMap('new'))
    assert.equal((await fresh).map.source.sha256, 'new')
    // 옛 요청이 나중에 끝남: 그 요청을 기다리던 호출자만 옛 결과를 받는다
    calls[0].respond(200, fakeMap('old'))
    assert.equal((await old).map.source.sha256, 'old')
    assert.equal((await fetchRailMap(live())).map.source.sha256, 'new')

    // 옛 요청 실패가 새 항목(받는 중)을 지우지 않는다
    calls.length = 0
    invalidateRailMap()
    const old2 = fetchRailMap(live())
    invalidateRailMap()
    const fresh2 = fetchRailMap(live())
    calls[0].respond(500, 'boom')
    await assert.rejects(old2, ApiError)
    const joined = fetchRailMap(live())
    assert.equal(calls.length, 2, '실패한 옛 요청 때문에 새 요청이 하나 더 생기면 안 된다')
    calls[1].respond(200, fakeMap('new2'))
    assert.equal(await joined, await fresh2)
  })

  await check('한 호출자의 취소는 그 호출자만 거절하고, 다른 호출자와 공통 요청은 그대로', async () => {
    calls.length = 0
    const leaving = new AbortController()
    const p1 = fetchRailMap(leaving.signal)
    const p2 = fetchRailMap(live())
    leaving.abort()
    await assert.rejects(p1, (e: unknown) => e instanceof DOMException && e.name === 'AbortError')
    await tick()
    assert.equal(calls[0].aborted(), false)
    calls[0].respond(200, fakeMap('a'))
    assert.equal((await p2).map.source.sha256, 'a')
  })

  await check('같은 틱 안의 다시 마운트(StrictMode · 화면 전환)는 진행 중 요청에 붙어 요청 1회', async () => {
    calls.length = 0
    const first = new AbortController()
    const p1 = fetchRailMap(first.signal)
    first.abort() // 정리(cleanup)
    const p2 = fetchRailMap(live()) // 같은 틱에 다시 마운트
    await assert.rejects(p1)
    await tick()
    assert.equal(calls.length, 1)
    assert.equal(calls[0].aborted(), false)
    calls[0].respond(200, fakeMap('a'))
    assert.equal((await p2).map.source.sha256, 'a')
  })

  await check('받는 중에 기다리는 호출자가 모두 떠나면 공통 요청을 멈추고, 다음 진입은 새로 요청한다', async () => {
    calls.length = 0
    const a = new AbortController()
    const b = new AbortController()
    const pa = fetchRailMap(a.signal)
    const pb = fetchRailMap(b.signal)
    a.abort()
    b.abort()
    await Promise.allSettled([pa, pb])
    await tick()
    assert.equal(calls[0].aborted(), true)
    const again = fetchRailMap(live())
    assert.equal(calls.length, 2)
    calls[1].respond(200, fakeMap('b'))
    assert.equal((await again).map.source.sha256, 'b')
  })

  await check('이미 받은 뒤에는 호출자가 모두 떠나도 캐시가 남는다(화면 이동 · 2D/3D 전환)', async () => {
    calls.length = 0
    const p = fetchRailMap(live())
    calls[0].respond(200, fakeMap('a'))
    const m = await p
    const gone = new AbortController()
    const p2 = fetchRailMap(gone.signal)
    gone.abort()
    await Promise.allSettled([p2])
    await tick()
    assert.equal(await fetchRailMap(live()), m)
    assert.equal(calls.length, 1)
  })

  await check('이미 취소된 signal은 요청 없이 거절', async () => {
    calls.length = 0
    const ac = new AbortController()
    ac.abort()
    await assert.rejects(fetchRailMap(ac.signal))
    assert.equal(calls.length, 0)
  })

  await check('요청 경로(맵 식별자 · 조건)가 다르면 공유하지 않고, 무효화도 경로별', async () => {
    calls.length = 0
    const pa = fetchRailMap(live(), '/api/v1/map?map=a')
    const pb = fetchRailMap(live(), '/api/v1/map?map=b')
    assert.equal(calls.length, 2)
    assert.deepEqual(
      calls.map((c) => c.path),
      ['/api/v1/map?map=a', '/api/v1/map?map=b'],
    )
    calls[0].respond(200, fakeMap('A'))
    calls[1].respond(200, fakeMap('B'))
    const [a, b] = await Promise.all([pa, pb])
    assert.equal(a.map.source.sha256, 'A')
    assert.equal(b.map.source.sha256, 'B')
    invalidateRailMap('/api/v1/map?map=a')
    assert.equal(await fetchRailMap(live(), '/api/v1/map?map=b'), b)
    assert.equal(calls.length, 2)
    const pa2 = fetchRailMap(live(), '/api/v1/map?map=a')
    assert.equal(calls.length, 3)
    calls[2].respond(200, fakeMap('A2'))
    assert.equal((await pa2).map.source.sha256, 'A2')
  })
} finally {
  globalThis.fetch = saved
}

console.log(`\n${passed}개 통과`)
