// DSH-530 공통 요청 계층(src/http/client.ts) 검사 — 가짜 fetch(실제 서버 · 로그 없음, 지어낸 장비 ID만). 실행: npm run test:http
// 쿼리 인코딩 · JSON 본문 · 오류 본문 해석 · 오류 종류(http · timeout · network · aborted · parse) · 시간 제한 · 호출자 취소 ·
// GET 재시도 규칙(503 · 네트워크만, 400 · POST · 취소는 아님) · Retry-After · 같은 GET 나눠 쓰기와 호출자별 취소 · AbortSignal.any 없는 브라우저 대체.
import assert from 'node:assert/strict'

import { ApiError, buildUrl, inflightCount, request } from '../src/http/client.ts'
import { callEndpoint, logContextEndpoint, logDetailEndpoint, logSummaryEndpoint } from '../src/http/endpoints.ts'
import { SimApiError, fetchCurrentRun, fetchHealth, fetchRuns, startRun } from '../src/sim/simApi.ts'

let passed = 0
async function check(name: string, fn: () => Promise<void> | void) {
  calls.length = 0
  reply = () => 'hang'
  // Node의 AbortSignal.timeout 타이머는 프로세스를 붙잡지 않는다(unref) — 시험 중에는 이벤트 루프를 살려 둔다
  const keepAlive = setInterval(() => {}, 1_000)
  try {
    await fn()
  } finally {
    clearInterval(keepAlive)
  }
  assert.equal(inflightCount(), 0, '끝난 뒤 나눠 쓰는 요청이 남으면 안 된다')
  passed++
  console.log(`ok - ${name}`)
}

// ---------------------------------------------------------------- 가짜 fetch

type Reply = { status: number; body?: unknown; headers?: Record<string, string> } | Error | 'hang'

interface Call {
  url: string
  init: RequestInit
  aborted(): boolean
  respond(status: number, body?: unknown, headers?: Record<string, string>): void
}

const calls: Call[] = []
/** 요청마다 자동 응답. 'hang'이면 시험이 respond로 직접 답한다 */
let reply: (index: number, call: Call) => Reply = () => 'hang'

function toResponse(status: number, body: unknown, headers: Record<string, string> = {}): Response {
  const text = body === undefined ? null : typeof body === 'string' ? body : JSON.stringify(body)
  return new Response(status === 204 ? null : text, { status, statusText: status === 200 ? 'OK' : 'ERR', headers })
}

const saved = globalThis.fetch
globalThis.fetch = ((input: string | URL | Request, init: RequestInit = {}) =>
  new Promise<Response>((resolve, reject) => {
    const signal = init.signal ?? undefined
    const call: Call = {
      url: String(input),
      init,
      aborted: () => signal?.aborted ?? false,
      respond: (status, body, headers) => resolve(toResponse(status, body, headers)),
    }
    calls.push(call)
    // 실제 fetch처럼 취소되면 signal.reason으로 거절(시간 제한이면 TimeoutError)
    if (signal?.aborted) return reject(signal.reason)
    signal?.addEventListener('abort', () => reject(signal.reason), { once: true })
    const r = reply(calls.length - 1, call)
    if (r === 'hang') return
    if (r instanceof Error) return reject(r)
    call.respond(r.status, r.body, r.headers)
  })) as typeof fetch

const FAST = [1, 1] as const
const networkDown = () => new TypeError('Failed to fetch')
const tick = () => new Promise<void>((r) => setTimeout(r, 0))
const isKind = (kind: ApiError['kind'], status?: number) => (e: unknown) =>
  e instanceof ApiError && e.kind === kind && (status === undefined || e.status === status)

try {
  // ---------------------------------------------------------------- 요청 모양

  await check('쿼리: undefined는 빼고 배열은 키 반복, 숫자 · 불리언은 글자로, 특수문자 인코딩, 빈 쿼리면 ? 없음', () => {
    assert.equal(buildUrl('/a', { x: 'OHT-1', n: 7, b: false, skip: undefined, many: ['p', 'q'] }), '/a?x=OHT-1&n=7&b=false&many=p&many=q')
    assert.equal(buildUrl('/a', { s: 'x/y z&k=한' }), '/a?s=x%2Fy+z%26k%3D%ED%95%9C')
    assert.equal(buildUrl('/a', {}), '/a')
    assert.equal(buildUrl('/a', { only: undefined }), '/a')
    assert.equal(buildUrl('/a'), '/a')
    assert.equal(buildUrl('/a?map=1', { b: 2 }), '/a?map=1&b=2')
  })

  await check('GET: 기본 메서드, Content-Type 없음, 응답 JSON을 돌려준다', async () => {
    reply = () => ({ status: 200, body: { ok: 1 } })
    const v = await request<{ ok: number }>({ path: '/api/x', query: { a: 'b' } })
    assert.deepEqual(v, { ok: 1 })
    assert.equal(calls[0].url, '/api/x?a=b')
    assert.equal(calls[0].init.method, 'GET')
    assert.equal(calls[0].init.body, undefined)
    assert.equal((calls[0].init.headers as Record<string, string>)['Content-Type'], undefined)
  })

  await check('JSON 본문: body가 있으면 기본 POST, Content-Type json, 본문은 JSON 글자', async () => {
    reply = () => ({ status: 200, body: { rows: [] } })
    await request({ path: '/api/search', body: { from: '2030-01-01T00:00:00Z', device_ids: ['OHT-EX-1'] } })
    assert.equal(calls[0].init.method, 'POST')
    assert.equal((calls[0].init.headers as Record<string, string>)['Content-Type'], 'application/json')
    assert.equal(calls[0].init.body, '{"from":"2030-01-01T00:00:00Z","device_ids":["OHT-EX-1"]}')
  })

  await check('cache 모드 · 추가 헤더를 그대로 넘긴다(맵 no-store)', async () => {
    reply = () => ({ status: 200, body: {} })
    await request({ path: '/api/v1/map', cache: 'no-store', headers: { 'X-Test': '1' } })
    assert.equal(calls[0].init.cache, 'no-store')
    assert.equal((calls[0].init.headers as Record<string, string>)['X-Test'], '1')
  })

  await check('204 · 빈 본문은 undefined', async () => {
    reply = () => ({ status: 204 })
    assert.equal(await request({ path: '/api/empty', method: 'POST' }), undefined)
  })

  await check('검사기: 결과를 바꾸고, 검사기가 던진 오류는 ApiError로 감싸지 않는다', async () => {
    reply = () => ({ status: 200, body: { n: 2 } })
    assert.equal(await request({ path: '/api/v', validate: (v) => (v as { n: number }).n * 10 }), 20)
    class ShapeError extends Error {}
    await assert.rejects(request({ path: '/api/v2', validate: () => { throw new ShapeError('형식') } }), (e: unknown) => e instanceof ShapeError && !(e instanceof ApiError))
  })

  // ---------------------------------------------------------------- 오류 해석 · 종류

  await check('http: {error, message} 본문이면 그 값, body에 본문 전체, instanceof ApiError · Error', async () => {
    reply = () => ({ status: 400, body: { error: 'BAD_RANGE', message: '기간이 깁니다', retryAfterSec: 3 } })
    const e = await request({ path: '/api/bad' }).catch((x: unknown) => x)
    assert.ok(e instanceof ApiError && e instanceof Error)
    assert.equal(e.kind, 'http')
    assert.equal(e.status, 400)
    assert.equal(e.code, 'BAD_RANGE')
    assert.equal(e.message, '기간이 깁니다')
    assert.deepEqual(e.body, { error: 'BAD_RANGE', message: '기간이 깁니다', retryAfterSec: 3 })
    assert.equal(calls.length, 1, '400은 다시 보내지 않는다')
  })

  await check('http: JSON이 아닌 오류(프록시 HTML 등)는 HTTP_<상태> · statusText, body 없음', async () => {
    reply = () => ({ status: 500, body: '<html>boom</html>' })
    const e = await request({ path: '/api/html' }).catch((x: unknown) => x)
    assert.ok(e instanceof ApiError)
    assert.equal(e.code, 'HTTP_500')
    assert.equal(e.message, 'ERR')
    assert.equal(e.body, undefined)
    assert.equal(calls.length, 1, '500은 다시 보내지 않는다')
  })

  await check('http: 기존 생성자(status, code, message)는 kind http', () => {
    const e = new ApiError(503, 'STATS_BUSY', '바쁨')
    assert.equal(e.kind, 'http')
    assert.equal(e.name, 'ApiError')
  })

  await check('parse: 성공 응답이 JSON이 아니면 kind parse(상태 그대로)', async () => {
    reply = () => ({ status: 200, body: 'not json' })
    await assert.rejects(request({ path: '/api/nj' }), (e: unknown) => isKind('parse', 200)(e) && (e as ApiError).code === 'INVALID_JSON')
  })

  await check('network: 응답을 못 받으면 kind network · status 0(POST라 다시 보내지 않음)', async () => {
    reply = () => networkDown()
    await assert.rejects(request({ path: '/api/net', body: {} }), (e: unknown) => isKind('network', 0)(e) && (e as ApiError).cause instanceof TypeError)
    assert.equal(calls.length, 1)
  })

  await check('timeout: 시간 제한을 넘으면 kind timeout(name TimeoutError) · 요청은 취소되고 GET이어도 다시 보내지 않는다', async () => {
    const e = await request({ path: '/api/slow', timeoutMs: 30, retryDelaysMs: FAST }).catch((x: unknown) => x)
    assert.ok(isKind('timeout', 0)(e))
    assert.equal((e as ApiError).name, 'TimeoutError')
    assert.equal(calls.length, 1)
    assert.equal(calls[0].aborted(), true)
  })

  await check('timeout: 재시도 대기까지 포함한 전체 시간이다', async () => {
    reply = () => ({ status: 503, body: 'down' })
    const t0 = Date.now()
    await assert.rejects(request({ path: '/api/slow2', timeoutMs: 50, retryDelaysMs: [10_000] }), isKind('timeout'))
    assert.ok(Date.now() - t0 < 2_000)
    assert.equal(calls.length, 1)
  })

  await check('aborted: 받는 중에 호출자가 취소하면 kind aborted · name AbortError(기존 검사 그대로) · cause는 취소 사유', async () => {
    const ac = new AbortController()
    const p = request({ path: '/api/abort', body: {} })
    const q = request({ path: '/api/abort2', method: 'POST', signal: ac.signal })
    const reason = new DOMException('화면 떠남', 'AbortError')
    ac.abort(reason)
    const e = await q.catch((x: unknown) => x)
    assert.ok(isKind('aborted', 0)(e))
    assert.equal((e as Error).name, 'AbortError')
    assert.equal((e as ApiError).cause, reason)
    assert.equal(calls[1].aborted(), true)
    assert.equal(calls[0].aborted(), false, '다른 요청은 그대로')
    calls[0].respond(200, {})
    await p
  })

  await check('aborted: 이미 취소된 signal은 요청 없이 거절', async () => {
    const ac = new AbortController()
    ac.abort()
    await assert.rejects(request({ path: '/api/pre', signal: ac.signal }), isKind('aborted'))
    await assert.rejects(request({ path: '/api/pre', method: 'POST', signal: ac.signal }), isKind('aborted'))
    assert.equal(calls.length, 0)
  })

  await check('aborted: 오류 본문을 읽기 전에 취소돼도 aborted', async () => {
    const ac = new AbortController()
    reply = () => 'hang'
    const p = request({ path: '/api/abort3', method: 'POST', signal: ac.signal })
    ac.abort()
    await assert.rejects(p, isKind('aborted'))
  })

  // ---------------------------------------------------------------- GET 재시도

  await check('재시도: GET 503 → 200이면 성공(2회 요청)', async () => {
    reply = (i) => (i === 0 ? { status: 503, body: { error: 'STORE_UNAVAILABLE' } } : { status: 200, body: { ok: true } })
    assert.deepEqual(await request({ path: '/api/r1', retryDelaysMs: FAST }), { ok: true })
    assert.equal(calls.length, 2)
  })

  await check('재시도: GET 네트워크 오류 · 502 · 504도 다시 보낸다', async () => {
    reply = (i) => (i === 0 ? networkDown() : i === 1 ? { status: 502, body: 'bad gateway' } : { status: 200, body: 1 })
    assert.equal(await request({ path: '/api/r2', retryDelaysMs: FAST }), 1)
    assert.equal(calls.length, 3)
    calls.length = 0
    reply = (i) => (i === 0 ? { status: 504, body: '' } : { status: 200, body: 2 })
    assert.equal(await request({ path: '/api/r2b', retryDelaysMs: FAST }), 2)
    assert.equal(calls.length, 2)
  })

  await check('재시도: 최대 2번(모두 실패하면 마지막 오류)', async () => {
    reply = () => ({ status: 503, body: { error: 'STORE_UNAVAILABLE', message: '저장소 없음' } })
    await assert.rejects(request({ path: '/api/r3', retryDelaysMs: FAST }), (e: unknown) => isKind('http', 503)(e) && (e as ApiError).code === 'STORE_UNAVAILABLE')
    assert.equal(calls.length, 3)
  })

  await check('재시도 안 함: 400 · 404 · 500 · POST 503 · POST 네트워크 오류 · retry:false', async () => {
    for (const status of [400, 404, 500]) {
      calls.length = 0
      reply = () => ({ status, body: {} })
      await assert.rejects(request({ path: `/api/n${status}`, retryDelaysMs: FAST }), isKind('http', status))
      assert.equal(calls.length, 1, `${status}`)
    }
    calls.length = 0
    reply = () => ({ status: 503, body: {} })
    await assert.rejects(request({ path: '/api/post503', body: {}, retryDelaysMs: FAST }), isKind('http', 503))
    assert.equal(calls.length, 1)
    calls.length = 0
    reply = () => networkDown()
    await assert.rejects(request({ path: '/api/postnet', method: 'POST', retryDelaysMs: FAST }), isKind('network'))
    assert.equal(calls.length, 1)
    calls.length = 0
    reply = () => ({ status: 503, body: {} })
    await assert.rejects(request({ path: '/api/noretry', retry: false, retryDelaysMs: FAST }), isKind('http', 503))
    assert.equal(calls.length, 1)
  })

  await check('재시도 안 함: 재시도 대기 중 호출자가 취소하면 aborted로 끝나고 더 보내지 않는다', async () => {
    reply = () => ({ status: 503, body: {} })
    const ac = new AbortController()
    const p = request({ path: '/api/r4', signal: ac.signal, retryDelaysMs: [200, 200] })
    await tick()
    await tick()
    assert.equal(calls.length, 1)
    ac.abort()
    await assert.rejects(p, isKind('aborted'))
    await new Promise((r) => setTimeout(r, 250))
    assert.equal(calls.length, 1)
  })

  await check('Retry-After: 5초 이하면 그 값으로 기다린다(기본 간격 대신)', async () => {
    reply = (i) => (i === 0 ? { status: 503, body: {}, headers: { 'Retry-After': '0' } } : { status: 200, body: JSON.stringify('ok') })
    const t0 = Date.now()
    assert.equal(await request({ path: '/api/ra0', retryDelaysMs: [5_000, 5_000] }), 'ok')
    assert.ok(Date.now() - t0 < 1_000, 'Retry-After 0이면 기본 5초를 기다리지 않는다')
    assert.equal(calls.length, 2)

    calls.length = 0
    reply = (i) => (i === 0 ? { status: 503, body: {}, headers: { 'Retry-After': '1' } } : { status: 200, body: JSON.stringify('ok1') })
    const t1 = Date.now()
    assert.equal(await request({ path: '/api/ra1', retryDelaysMs: FAST }), 'ok1')
    assert.ok(Date.now() - t1 >= 900, 'Retry-After 1이면 1초 기다린다')
  })

  await check('Retry-After: 5초보다 길면 다시 보내지 않는다 · 날짜 형식은 기본 간격', async () => {
    reply = () => ({ status: 503, body: { error: 'STATS_BUSY' }, headers: { 'Retry-After': '10' } })
    await assert.rejects(request({ path: '/api/ra10', retryDelaysMs: FAST }), (e: unknown) => isKind('http', 503)(e) && (e as ApiError).code === 'STATS_BUSY')
    assert.equal(calls.length, 1)
    calls.length = 0
    reply = (i) => (i === 0 ? { status: 503, body: {}, headers: { 'Retry-After': 'Wed, 21 Oct 2015 07:28:00 GMT' } } : { status: 200, body: 3 })
    assert.equal(await request({ path: '/api/radate', retryDelaysMs: FAST }), 3)
    assert.equal(calls.length, 2)
  })

  // ---------------------------------------------------------------- 같은 GET 나눠 쓰기

  await check('나눠 쓰기: 받는 중인 같은 GET은 요청 1회, 결과는 호출자마다 따로 읽은 객체', async () => {
    const ps = [request({ path: '/api/d', query: { a: 1 } }), request({ path: '/api/d?a=1' }), request({ path: '/api/d', query: { a: 1 } })]
    assert.equal(calls.length, 1)
    assert.equal(inflightCount(), 1)
    calls[0].respond(200, { list: [1] })
    const [a, b, c] = (await Promise.all(ps)) as { list: number[] }[]
    assert.deepEqual(a, { list: [1] })
    assert.deepEqual(b, a)
    assert.notEqual(a, b, '한 호출자가 결과를 고쳐도 다른 호출자에 번지지 않게')
    assert.notEqual(b, c)
  })

  await check('나눠 쓰기: 호출자마다 자기 검사기를 쓴다', async () => {
    const p1 = request({ path: '/api/dv', validate: (v) => (v as number) + 1 })
    const p2 = request({ path: '/api/dv', validate: (v) => String(v) })
    calls[0].respond(200, 41)
    assert.equal(await p1, 42)
    assert.equal(await p2, '41')
    assert.equal(calls.length, 1)
  })

  await check('나눠 쓰기 안 함: URL이 다르거나 POST거나 dedupe:false, 끝난 뒤의 같은 GET', async () => {
    reply = () => ({ status: 200, body: {} })
    await Promise.all([request({ path: '/api/e', query: { a: 1 } }), request({ path: '/api/e', query: { a: 2 } })])
    assert.equal(calls.length, 2)
    await Promise.all([request({ path: '/api/e', body: {} }), request({ path: '/api/e', body: {} })])
    assert.equal(calls.length, 4)
    await Promise.all([request({ path: '/api/e', dedupe: false }), request({ path: '/api/e', dedupe: false })])
    assert.equal(calls.length, 6)
    await request({ path: '/api/e' })
    await request({ path: '/api/e' })
    assert.equal(calls.length, 8, '결과를 캐시하지 않는다')
  })

  await check('나눠 쓰기: 오류는 기다리던 호출자 모두에게, 다음 호출은 새로 요청', async () => {
    const ps = [request({ path: '/api/f', retry: false }), request({ path: '/api/f' })]
    calls[0].respond(400, { error: 'BAD' })
    for (const p of ps) await assert.rejects(p, (e: unknown) => e instanceof ApiError && e.code === 'BAD')
    reply = () => ({ status: 200, body: JSON.stringify('again') })
    assert.equal(await request({ path: '/api/f' }), 'again')
    assert.equal(calls.length, 2)
  })

  await check('호출자별 취소: 한 호출자가 취소해도 공통 요청 · 다른 호출자는 그대로', async () => {
    const leaving = new AbortController()
    const p1 = request({ path: '/api/g', signal: leaving.signal })
    const p2 = request({ path: '/api/g', signal: new AbortController().signal })
    const p3 = request({ path: '/api/g' })
    leaving.abort()
    await assert.rejects(p1, (e: unknown) => isKind('aborted')(e) && (e as Error).name === 'AbortError')
    await tick()
    assert.equal(calls[0].aborted(), false)
    calls[0].respond(200, { v: 1 })
    assert.deepEqual(await p2, { v: 1 })
    assert.deepEqual(await p3, { v: 1 })
    assert.equal(calls.length, 1)
  })

  await check('호출자별 취소: 모두 취소하면 공통 요청을 멈추고 지운다 — 다음 호출은 새로 요청', async () => {
    const a = new AbortController()
    const b = new AbortController()
    const pa = request({ path: '/api/h', signal: a.signal })
    const pb = request({ path: '/api/h', signal: b.signal })
    a.abort()
    assert.equal(calls[0].aborted(), false, '아직 한 호출자가 기다린다')
    b.abort()
    await assert.rejects(pa, isKind('aborted'))
    await assert.rejects(pb, isKind('aborted'))
    assert.equal(calls[0].aborted(), true)
    assert.equal(inflightCount(), 0)
    reply = () => ({ status: 200, body: JSON.stringify('fresh') })
    assert.equal(await request({ path: '/api/h' }), 'fresh')
    assert.equal(calls.length, 2)
  })

  await check('호출자별 취소: 취소 뒤 같은 틱에 다시 부르면 새 요청(멈춘 요청에 붙지 않음)', async () => {
    const first = new AbortController()
    const p1 = request({ path: '/api/i', signal: first.signal })
    first.abort()
    const p2 = request({ path: '/api/i' })
    await assert.rejects(p1, isKind('aborted'))
    assert.equal(calls.length, 2)
    assert.equal(calls[0].aborted(), true)
    calls[1].respond(200, JSON.stringify('ok'))
    assert.equal(await p2, 'ok')
  })

  await check('나눠 쓰는 요청도 재시도한다(호출자 모두 같은 결과)', async () => {
    reply = (i) => (i === 0 ? { status: 503, body: {} } : { status: 200, body: JSON.stringify('after-retry') })
    const ps = [request({ path: '/api/j', retryDelaysMs: FAST }), request({ path: '/api/j' })]
    assert.deepEqual(await Promise.all(ps), ['after-retry', 'after-retry'])
    assert.equal(calls.length, 2)
  })

  // ---------------------------------------------------------------- AbortSignal.any · timeout 없는 브라우저

  await check('대체 구현: AbortSignal.any · AbortSignal.timeout이 없어도 시간 제한 · 취소 · 재시도가 같다', async () => {
    const sig = AbortSignal as unknown as { any?: unknown; timeout?: unknown }
    const savedAny = sig.any
    const savedTimeout = sig.timeout
    sig.any = undefined
    sig.timeout = undefined
    try {
      await assert.rejects(request({ path: '/api/fb1', timeoutMs: 30 }), isKind('timeout'))
      assert.equal(calls[0].aborted(), true)
      const ac = new AbortController()
      const p = request({ path: '/api/fb2', method: 'POST', signal: ac.signal })
      ac.abort()
      await assert.rejects(p, isKind('aborted'))
      assert.equal(calls[1].aborted(), true)
      calls.length = 0
      reply = (i) => (i === 0 ? networkDown() : { status: 200, body: JSON.stringify('fb') })
      assert.equal(await request({ path: '/api/fb3', signal: new AbortController().signal, retryDelaysMs: FAST }), 'fb')
      assert.equal(calls.length, 2)
    } finally {
      sig.any = savedAny
      sig.timeout = savedTimeout
    }
  })

  // ---------------------------------------------------------------- 엔드포인트 정의(예전 쿼리 모양 유지)

  await check('엔드포인트: 상세 · 앞뒤 · 요약 쿼리는 예전 api.ts와 같은 키 · 순서 · 값', async () => {
    reply = () => ({ status: 200, body: {} })
    await callEndpoint(logDetailEndpoint, { device_id: 'OHT-EX-1', source: 'a/b.jsonl', offset: 7, storage_status: 'stored' }).catch(() => undefined)
    assert.equal(calls[0].url, '/api/v1/logs/detail?device_id=OHT-EX-1&source=a%2Fb.jsonl&offset=7&storage_status=stored')
    await callEndpoint(logContextEndpoint, { deviceId: 'OHT-EX-1', source: 's', offset: 3, before: 20, after: 30 }).catch(() => undefined)
    assert.equal(calls[1].url, '/api/v1/logs/context?deviceId=OHT-EX-1&source=s&offset=3&before=20&after=30')
    await callEndpoint(logSummaryEndpoint, { from: '2030-01-01T00:00:00Z', to: '2030-01-01T01:00:00Z' })
    assert.equal(calls[2].url, '/api/v1/logs/summary?from=2030-01-01T00%3A00%3A00Z&to=2030-01-01T01%3A00%3A00Z')
  })
  await check('실행기(sim): 연결 못 함 · JSON 아닌 5xx는 RUNNER_UNREACHABLE, 그 밖은 SimApiError(본문 extra), 다시 보내지 않음', async () => {
    reply = () => networkDown()
    await assert.rejects(fetchHealth(), (e: unknown) => e instanceof ApiError && e.status === 0 && e.code === 'RUNNER_UNREACHABLE')
    assert.equal(calls.length, 1)
    calls.length = 0
    reply = () => ({ status: 502, body: 'proxy error' })
    await assert.rejects(fetchCurrentRun(), (e: unknown) => e instanceof SimApiError && e.status === 502 && e.code === 'RUNNER_UNREACHABLE')
    assert.equal(calls.length, 1)
    calls.length = 0
    reply = () => ({ status: 409, body: { error: 'RUN_ACTIVE', message: '실행 중', retryAfterSec: 4 } })
    const e = await startRun({ vehicles: 1, profile: 'idle', speed: 1, durationSec: 60, seed: 1, map: false, extraEvents: false }).catch((x: unknown) => x)
    assert.ok(e instanceof SimApiError)
    assert.equal(e.code, 'RUN_ACTIVE')
    assert.equal(e.extra.retryAfterSec, 4)
    assert.equal(calls[0].init.method, 'POST')
    calls.length = 0
    reply = () => ({ status: 200, body: { runs: [] } })
    assert.deepEqual(await fetchRuns(), [])
    assert.equal(calls[0].url, '/sim/v1/runs')
  })
} finally {
  globalThis.fetch = saved
}

console.log(`\n${passed}개 통과`)
