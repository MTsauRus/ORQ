// DSH-530 실시간 위치 전송 전환(fallbackLiveTransport.ts) 검사 — 가짜 SSE · 가짜 폴링 전송, 가짜 타이머. 실행: npm run test:map
// SSE만의 실패(스트림은 열렸는데 메시지 없음 · SSE가 아닌 응답)가 3번 이어지면 폴링으로, 서버 · 네트워크 실패(503 등)는 SSE 그대로,
// 폴링 중 1분마다 SSE를 다시 시도하고 그 시도가 실패하면 바로 폴링으로 돌아간다.
import assert from 'node:assert/strict'

import type { LiveSnapshot, LiveStreamMessage } from '../src/map/position/liveContract.ts'
import type { LiveTransport } from '../src/map/position/liveFeed.ts'
import { FallbackLiveTransport, RETRY_SSE_MS } from '../src/map/position/fallbackLiveTransport.ts'

let passed = 0
function check(name: string, fn: () => void) {
  fn()
  passed++
  console.log(`ok - ${name}`)
}

type Handlers = { message(m: LiveStreamMessage): void; closed(reason: string): void }

/** 가짜 SSE: open 마다 handlers 를 기록, 시험이 헤더 받음 · 메시지 · 닫힘을 일으킨다 */
class FakeSse implements LiveTransport {
  readonly snapshotInStream = true
  opens = 0
  headersReceived = false
  last: Handlers | null = null
  closedByClient = 0
  open(h: Handlers) {
    this.opens++
    this.headersReceived = false
    this.last = h
    return { close: () => void this.closedByClient++ }
  }
  snapshot(): Promise<LiveSnapshot> {
    return Promise.reject(new Error('unused'))
  }
}

class FakePoll implements LiveTransport {
  opens = 0
  closes = 0
  last: Handlers | null = null
  open(h: Handlers) {
    this.opens++
    this.last = h
    return { close: () => void this.closes++ }
  }
  snapshot(): Promise<LiveSnapshot> {
    return Promise.reject(new Error('unused'))
  }
}

/** 가짜 타이머(시험이 직접 돌린다) */
function timers() {
  const pending = new Map<number, { fn: () => void; ms: number }>()
  let id = 0
  return {
    pending,
    setTimeout: (fn: () => void, ms: number) => (pending.set(++id, { fn, ms }), id),
    clearTimeout: (h: unknown) => void pending.delete(h as number),
    fire() {
      const [[k, t]] = [...pending.entries()]
      pending.delete(k)
      t.fn()
      return t.ms
    },
  }
}

const HB: LiveStreamMessage = { type: 'heartbeat', streamId: 's', streamSeq: 0, serverTime: 1 }

function setup() {
  const sse = new FakeSse()
  const poll = new FakePoll()
  const t = timers()
  const f = new FallbackLiveTransport({ sse, poll, setTimeout: t.setTimeout, clearTimeout: t.clearTimeout })
  const noop: Handlers = { message() {}, closed() {} }
  return { sse, poll, t, f, noop }
}

check('스트림이 열렸는데 메시지 없이 화면이 닫음(하트비트 끊김)이 3번 이어지면 폴링으로 — 2번까지는 SSE', () => {
  const { sse, poll, f, noop } = setup()
  for (let i = 1; i <= 3; i++) {
    assert.equal(f.mode, 'sse')
    const c = f.open(noop)
    sse.headersReceived = true
    c.close()
  }
  assert.equal(f.mode, 'poll')
  assert.equal(f.stats.toPoll, 1)
  assert.equal(sse.opens, 3)
  f.open(noop)
  assert.equal(poll.opens, 1)
  assert.equal(f.snapshotInStream, false, '폴링 연결은 다시 맞출 때 연결을 둔 채 Snapshot만')
})

check('SSE가 아닌 응답 · 메시지 없는 정상 종료(eof)도 SSE만의 실패로 센다', () => {
  const { sse, f, noop } = setup()
  f.open(noop)
  sse.last!.closed('not-event-stream')
  f.open(noop)
  sse.last!.closed('eof')
  f.open(noop)
  sse.last!.closed('eof')
  assert.equal(f.mode, 'poll')
})

check('서버 · 네트워크 실패(503 · 5xx · network · 헤더 전에 화면이 닫음)는 몇 번이어도 SSE 그대로', () => {
  const { sse, poll, f, noop } = setup()
  for (let i = 0; i < 10; i++) {
    f.open(noop)
    sse.last!.closed(i % 2 ? 'http-503' : 'network')
    const c = f.open(noop)
    c.close() // 헤더 받기 전에 닫음
  }
  assert.equal(f.mode, 'sse')
  assert.equal(poll.opens, 0)
  assert.equal(f.snapshotInStream, true)
})

check('메시지를 받은 연결이 있으면 실패 수를 처음부터(2번 실패 → 성공 → 2번 실패면 SSE 그대로)', () => {
  const { sse, f, noop } = setup()
  const fail = () => {
    const c = f.open(noop)
    sse.headersReceived = true
    c.close()
  }
  fail()
  fail()
  f.open(noop)
  sse.headersReceived = true
  sse.last!.message(HB)
  sse.last!.closed('eof')
  fail()
  fail()
  assert.equal(f.mode, 'sse')
})

check('폴링 중 1분마다 SSE를 다시 시도: 폴링 연결을 닫고 closed(retry-sse) → 다음 연결은 SSE, 메시지가 오면 SSE에 남는다', () => {
  const { sse, poll, t, f, noop } = setup()
  for (let i = 0; i < 3; i++) {
    const c = f.open(noop)
    sse.headersReceived = true
    c.close()
  }
  let reason = ''
  f.open({ message() {}, closed: (r) => (reason = r) })
  assert.equal(t.pending.size, 1)
  assert.equal(t.fire(), RETRY_SSE_MS)
  assert.equal(reason, 'retry-sse')
  assert.equal(poll.closes, 1)
  assert.equal(f.mode, 'sse')
  f.open(noop)
  assert.equal(sse.opens, 4)
  sse.headersReceived = true
  sse.last!.message(HB)
  assert.equal(f.mode, 'sse')
  assert.equal(f.stats.toSse, 1)
})

check('다시 시도한 SSE가 또 막히면(메시지 없음 · 서버 실패 모두) 3번을 기다리지 않고 바로 폴링으로', () => {
  for (const how of ['silent', 'http-503'] as const) {
    const { sse, t, f, noop } = setup()
    for (let i = 0; i < 3; i++) {
      const c = f.open(noop)
      sse.headersReceived = true
      c.close()
    }
    f.open(noop)
    t.fire()
    const c = f.open(noop)
    if (how === 'silent') {
      sse.headersReceived = true
      c.close()
    } else sse.last!.closed(how)
    assert.equal(f.mode, 'poll', how)
    assert.equal(f.stats.toPoll, 2, how)
  }
})

check('폴링 연결을 화면이 닫으면(정지 · 끊김) 1분 타이머도 지운다 — 타이머가 남지 않음', () => {
  const { sse, t, f, noop } = setup()
  for (let i = 0; i < 3; i++) {
    const c = f.open(noop)
    sse.headersReceived = true
    c.close()
  }
  const c = f.open(noop)
  assert.equal(t.pending.size, 1)
  c.close()
  assert.equal(t.pending.size, 0)
})

console.log(`\n${passed} passed`)
