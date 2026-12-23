// DSH-514 실시간 위치 SSE 전송(LiveTransport 구현). 잠정 계약 v0.2(서버와 합의 전) — 실제 서버 API는 아직 없다.
// 스트림은 GET {streamPath}(text/event-stream), 처음 상태는 GET {snapshotPath}(JSON). 응답 해석은 liveWireCodec.ts가 맡는다.
//
// EventSource 대신 fetch 스트림으로 읽는다:
// - EventSource는 오류마다 스스로 다시 연결해(끌 수 없음) 수신 모듈(LiveFeed)의 재연결 · 지수 대기와 겹친다
// - HTTP 상태(503 등)를 알 수 없고, 요청을 AbortSignal로 끊을 수 없으며, Node 시험 환경에 기본으로 없다
// 그래서 이 전송은 재연결 · 타이머를 전혀 두지 않는다. 끊기면 closed(이유)를 한 번 알리고 끝 — 다시 연결은 LiveFeed가 open()을 다시 부를 때뿐이다.
// 하트비트 · 끊김 판단도 LiveFeed가 메시지 시각으로 한다(SSE 주석 줄은 메시지가 아니므로 넘기지 않는다).
import type { LiveSnapshot, LiveStreamMessage } from './liveContract.ts'
import type { LiveTransport } from './liveFeed.ts'
import { LiveContractError, v02Codec, type LiveWireCodec } from './liveWireCodec.ts'

export interface SseLiveTransportOptions {
  /** 서버 주소 앞부분. 화면은 같은 출처('')를 쓴다. Node 시험은 http://127.0.0.1:포트 */
  baseUrl?: string
  /** 잠정 계약 v0.2 경로(서버 합의 뒤 바뀔 수 있다) */
  streamPath?: string
  snapshotPath?: string
  /** 서버 JSON 해석(기본 v0.2) */
  codec?: LiveWireCodec
  /** 기본 globalThis.fetch(시험에서 바꿔 끼운다) */
  fetch?: typeof fetch
  /**
   * DSH-530 스트림 첫 메시지로 Snapshot을 받는다(GET {streamPath}?snapshot=true). 따로 Snapshot을 요청하지 않으므로 api 인스턴스가
   * 여러 대(LB 라운드 로빈)여도 Snapshot과 스트림이 같은 인스턴스다. 서버가 옛 버전이라 첫 메시지가 Snapshot이 아니면 따로 요청한다.
   * 기본 false(옛 방식)
   */
  snapshotInStream?: boolean
}

export const LIVE_STREAM_PATH = '/api/v1/live/stream'
export const LIVE_SNAPSHOT_PATH = '/api/v1/live/snapshot'

/** 끊긴 이유(closed에 넘김). LiveFeed 통계에 'disconnect:<이유>'로 남는다 */
export type SseCloseReason = 'eof' | 'network' | 'not-event-stream' | 'contract' | 'handler-error' | `http-${number}`

/** 한 줄 · 한 이벤트(data 합계) 글자 수 상한. 넘으면 계약 위반으로 닫는다(줄바꿈 없는 응답이 메모리를 끝없이 쓰지 않게) */
export const SSE_MAX_EVENT_CHARS = 16 * 1024 * 1024

/** 받은 메시지를 넘겼더니 받는 쪽(수신 모듈)이 예외를 던짐 — 네트워크 오류로 숨기지 않는다 */
class SseHandlerError extends Error {
  readonly original: unknown
  constructor(original: unknown) {
    super('live message handler threw')
    this.original = original
  }
}

/** Snapshot 요청이 HTTP 오류로 끝남(서버 오류 코드가 있으면 code) */
export class LiveHttpError extends Error {
  readonly status: number
  readonly code: string | null
  constructor(status: number, code: string | null) {
    super(`HTTP ${status}${code ? ` ${code}` : ''}`)
    this.name = 'LiveHttpError'
    this.status = status
    this.code = code
  }
}

/**
 * SSE 본문 해석기(WHATWG 규칙 중 이 전송에 필요한 것). 조각난 청크 · CRLF · 여러 줄 data · 주석 · BOM을 처리한다.
 * 이미 훑은 글자는 다시 훑지 않는다(큰 Delta 한 줄이 여러 청크로 와도 선형). 줄 · 이벤트가 maxChars를 넘으면 LiveContractError.
 */
export function createSseParser(onEvent: (event: string, data: string) => void, maxChars = SSE_MAX_EVENT_CHARS): { push(text: string): void } {
  let buf = ''
  /** buf에서 이미 훑은(줄바꿈 없는) 앞부분 길이 */
  let scanned = 0
  let first = true
  let event = ''
  let data: string[] = []
  let dataChars = 0
  let pendingCr = false
  const line = (l: string) => {
    if (l === '') {
      if (data.length > 0) onEvent(event || 'message', data.join('\n'))
      event = ''
      data = []
      dataChars = 0
      return
    }
    if (l.startsWith(':')) return // 주석(서버 하트비트 주석 등) — 메시지가 아니다
    const i = l.indexOf(':')
    const field = i < 0 ? l : l.slice(0, i)
    let value = i < 0 ? '' : l.slice(i + 1)
    if (value.startsWith(' ')) value = value.slice(1)
    if (field === 'event') event = value
    else if (field === 'data') {
      dataChars += value.length + 1
      if (dataChars > maxChars) throw new LiveContractError(`SSE 이벤트가 ${maxChars}자를 넘음`)
      data.push(value)
    }
    // id · retry는 쓰지 않는다(이어 받기는 Snapshot으로, 재연결은 LiveFeed가)
  }
  return {
    push(text) {
      if (first && text.length > 0) {
        first = false
        if (text.charCodeAt(0) === 0xfeff) text = text.slice(1)
      }
      buf += text
      let start = 0
      for (let i = scanned; i < buf.length; i++) {
        const c = buf.charCodeAt(i)
        if (c === 10 && pendingCr) {
          // 앞 청크 끝의 CR과 이어진 LF — 이미 줄을 끝냈다
          pendingCr = false
          start = i + 1
          continue
        }
        pendingCr = false
        if (c === 13 || c === 10) {
          line(buf.slice(start, i))
          if (c === 13) {
            if (i + 1 < buf.length) {
              if (buf.charCodeAt(i + 1) === 10) i++
            } else pendingCr = true
          }
          start = i + 1
        }
      }
      buf = buf.slice(start)
      scanned = buf.length
      if (buf.length > maxChars) throw new LiveContractError(`SSE 한 줄이 ${maxChars}자를 넘음`)
    },
  }
}

/** 지금 열린 스트림 하나(전송 하나가 동시에 하나만 연다 — LiveFeed가 새로 열기 전에 옛 것을 닫는다) */
interface Conn {
  /** 응답 헤더를 받아 스트림이 열렸는지. Snapshot은 이것을 기다린 뒤 요청한다 */
  ready: Promise<void>
  /** DSH-530 스트림 첫 메시지의 Snapshot(snapshotInStream). 첫 메시지가 Snapshot이 아니면 null(옛 서버 — 따로 요청) */
  inline: Promise<LiveSnapshot | null> | null
  /** DSH-530 응답 헤더를 받았는지 */
  opened: boolean
  /** 알림 없이 닫는다 */
  close(): void
}

/**
 * LiveTransport의 SSE 구현.
 * - open(): 스트림 요청을 보내고 바로 돌려준다. 메시지는 handlers.message로, 끊김은 handlers.closed로 **한 번만** 알린다.
 *   close()를 부른 뒤에는 어떤 알림도 하지 않는다(요청은 abort로 정리).
 * - snapshot(): 열린 스트림의 응답 헤더를 받은 **뒤에** 요청한다. 서버가 구독을 등록하기 전 상태로 Snapshot을 만들면
 *   그 사이 Delta가 비어 수신 모듈이 Snapshot을 다시 받아야 하기 때문이다(계약 제안서 v0.2 §5-1). 스트림이 실패하면 Snapshot도 실패.
 */
export class SseLiveTransport implements LiveTransport {
  private readonly base: string
  private readonly streamPath: string
  private readonly snapshotPath: string
  private readonly codec: LiveWireCodec
  private readonly doFetch: typeof fetch
  /** DSH-530 스트림 첫 메시지로 Snapshot을 받는지(LiveFeed가 다시 맞출 때 스트림째 다시 연다) */
  readonly snapshotInStream: boolean
  private conn: Conn | null = null
  /** 해석기가 모르는 이름이라 버린 SSE 이벤트 수 — 서버가 이벤트 이름을 다르게 보내면 여기만 늘고 하트비트 끊김이 반복된다(진단용) */
  ignoredEvents = 0

  constructor(options: SseLiveTransportOptions = {}) {
    this.base = options.baseUrl ?? ''
    this.streamPath = options.streamPath ?? LIVE_STREAM_PATH
    this.snapshotPath = options.snapshotPath ?? LIVE_SNAPSHOT_PATH
    this.codec = options.codec ?? v02Codec
    this.doFetch = options.fetch ?? ((input, init) => globalThis.fetch(input, init))
    this.snapshotInStream = options.snapshotInStream ?? false
  }

  /** 열려 있는 스트림이 있는지(시험 · 점검용) */
  get streaming(): boolean {
    return this.conn !== null
  }

  /** DSH-530 지금 스트림이 응답 헤더(200 · text/event-stream)까지 받았는지 — 폴링 전환 판단(fallbackLiveTransport)이 쓴다 */
  get headersReceived(): boolean {
    return this.conn?.opened ?? false
  }

  open(handlers: { message(m: LiveStreamMessage): void; closed(reason: string): void }): { close(): void } {
    // 새로 열기 전에 옛 스트림을 알림 없이 닫는다(LiveFeed는 이미 닫고 부르지만, 전송 혼자서도 둘을 열지 않게)
    this.conn?.close()
    const ac = new AbortController()
    let done = false
    let markReady!: () => void
    let failReady!: (e: unknown) => void
    const ready = new Promise<void>((res, rej) => {
      markReady = res
      failReady = rej
    })
    // 아무도 Snapshot을 기다리지 않을 때 거부가 처리 안 된 것으로 보이지 않게
    ready.catch(() => {})
    let resolveInline!: (s: LiveSnapshot | null) => void
    let rejectInline!: (e: unknown) => void
    const inline = this.snapshotInStream
      ? new Promise<LiveSnapshot | null>((res, rej) => {
          resolveInline = res
          rejectInline = rej
        })
      : null
    inline?.catch(() => {})
    const close = () => {
      if (done) return
      done = true
      ac.abort()
      if (this.conn === conn) this.conn = null
      failReady(new Error('stream closed by client'))
      if (inline) rejectInline(new Error('stream closed by client'))
    }
    const conn: Conn = { ready, inline, opened: false, close }
    this.conn = conn
    const finish = (reason: SseCloseReason) => {
      if (done) return
      done = true
      ac.abort()
      if (this.conn === conn) this.conn = null
      failReady(new Error(`stream closed: ${reason}`))
      if (inline) rejectInline(new Error(`stream closed: ${reason}`))
      handlers.closed(reason)
    }
    void this.run(ac.signal, () => ((conn.opened = true), markReady()), inline ? resolveInline : null, (m) => {
      if (done) return
      try {
        handlers.message(m)
      } catch (e) {
        throw new SseHandlerError(e)
      }
    }).then(
      (reason) => finish(reason),
      (e: unknown) => {
        if (e instanceof SseHandlerError) {
          // 받는 쪽 버그를 '네트워크 끊김'으로 숨기지 않는다(재연결은 그대로 LiveFeed가 한다)
          console.error('[live] 실시간 메시지 처리 중 오류', e.original)
          finish('handler-error')
        } else finish(e instanceof LiveContractError ? 'contract' : 'network')
      },
    )
    return { close }
  }

  /** 스트림 하나를 끝까지 읽는다. 정상으로 끝나면 이유를 돌려주고, 네트워크 · 계약 오류는 던진다 */
  private async run(
    signal: AbortSignal,
    ready: () => void,
    inline: ((s: LiveSnapshot | null) => void) | null,
    deliver: (m: LiveStreamMessage) => void,
  ): Promise<SseCloseReason> {
    const url = this.base + this.streamPath + (inline ? '?snapshot=true' : '')
    const res = await this.doFetch(url, { headers: { Accept: 'text/event-stream' }, cache: 'no-store', signal })
    if (!res.ok) {
      await res.body?.cancel().catch(() => {})
      return `http-${res.status}`
    }
    if (!(res.headers.get('content-type') ?? '').toLowerCase().startsWith('text/event-stream') || !res.body) {
      await res.body?.cancel().catch(() => {})
      return 'not-event-stream'
    }
    ready()
    let first = true
    const parser = createSseParser((event, data) => {
      if (first && inline) {
        first = false
        // DSH-530 첫 메시지가 Snapshot이면 메시지로 넘기지 않고 snapshot()에 준다(해석 실패는 계약 위반으로 닫는다)
        if (event === 'snapshot') {
          inline(this.codec.decodeSnapshot(data))
          return
        }
        inline(null)
      }
      first = false
      const m = this.codec.decodeStream(event, data)
      if (m) deliver(m)
      else this.ignoredEvents++
    })
    const reader = res.body.getReader()
    const decoder = new TextDecoder()
    try {
      for (;;) {
        const { done, value } = await reader.read()
        if (done) break
        parser.push(decoder.decode(value, { stream: true }))
      }
    } catch (e) {
      // 계약 위반 · 받는 쪽 오류로 읽기를 멈출 때도 응답 본문을 명시적으로 취소한다(abort에만 기대지 않음)
      await reader.cancel().catch(() => {})
      throw e
    } finally {
      reader.releaseLock()
    }
    return 'eof'
  }

  /** 열린 스트림이 없으면(전송을 단독으로 쓸 때) 기다리지 않고 바로 요청한다. LiveFeed는 항상 open() 뒤에 부른다 */
  async snapshot(signal: AbortSignal): Promise<LiveSnapshot> {
    const conn = this.conn
    if (conn?.inline) {
      // DSH-530 스트림 첫 메시지를 기다린다. Snapshot이 아니었으면(옛 서버) 아래에서 따로 요청한다
      const s = await new Promise<LiveSnapshot | null>((resolve, reject) => {
        if (signal.aborted) return reject(abortError())
        const onAbort = () => reject(abortError())
        signal.addEventListener('abort', onAbort, { once: true })
        conn.inline!.then(
          (v) => (signal.removeEventListener('abort', onAbort), resolve(v)),
          (e: unknown) => (signal.removeEventListener('abort', onAbort), reject(e)),
        )
      })
      if (s) return s
    }
    if (conn) {
      // 스트림이 열리기를 기다린다 — 그 사이 Snapshot 요청이 취소되면 바로 끝낸다
      await new Promise<void>((resolve, reject) => {
        if (signal.aborted) return reject(abortError())
        const onAbort = () => reject(abortError())
        signal.addEventListener('abort', onAbort, { once: true })
        conn.ready.then(
          () => (signal.removeEventListener('abort', onAbort), resolve()),
          (e: unknown) => (signal.removeEventListener('abort', onAbort), reject(e)),
        )
      })
    }
    const res = await this.doFetch(this.base + this.snapshotPath, { headers: { Accept: 'application/json' }, cache: 'no-store', signal })
    const text = await res.text()
    if (!res.ok) {
      let code: string | null = null
      try {
        const body: unknown = JSON.parse(text)
        if (typeof body === 'object' && body !== null && typeof (body as { error?: unknown }).error === 'string') code = (body as { error: string }).error
      } catch {
        // JSON이 아닌 오류(프록시 502 등)는 상태 코드만
      }
      throw new LiveHttpError(res.status, code)
    }
    return this.codec.decodeSnapshot(text)
  }
}

function abortError(): Error {
  return new DOMException('aborted', 'AbortError')
}
