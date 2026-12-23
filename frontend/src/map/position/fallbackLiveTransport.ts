// DSH-530 실시간 위치 전송: SSE(Snapshot을 스트림 첫 메시지로)를 기본으로 쓰고, SSE만의 문제로 보이는 실패가 이어지면
// 1초 폴링(pollLiveTransport, FIX-1111 서버 GET /api/v1/live/poll)으로 넘어간다. 폴링 중에는 retrySseMs(1분)마다 SSE를 다시 시도한다.
//
// "SSE만의 문제"는 중간 장비(사내 프록시 · 방화벽)가 오래 열린 응답을 모아 두거나 끊는 경우다 — 스트림이 열렸는데(응답 헤더 200)
// 메시지가 하나도 오지 않은 채 끝나거나(하트비트 끊김으로 화면이 닫음 · 서버가 바로 닫음) SSE가 아닌 응답이 온다. 이럴 땐 짧은 요청인
// 폴링이 지나간다. 반대로 서버 쪽 문제(503 준비 중 · 5xx · 연결 거부)는 폴링으로 바꿔도 같은 서버를 더 자주 부를 뿐이라 넘어가지 않고
// LiveFeed 의 늘어나는 재연결 간격을 그대로 탄다.
//
// 전송을 바꾸면 streamId 가 달라지므로 LiveFeed 는 새 스트림으로 보고 Snapshot부터 맞춘다(위치 계산은 같은 계산기 그대로).
import type { LiveSnapshot, LiveStreamMessage } from './liveContract.ts'
import type { LiveTransport } from './liveFeed.ts'
import { PollLiveTransport, type PollLiveTransportOptions } from './pollLiveTransport.ts'
import { SseLiveTransport, type SseLiveTransportOptions } from './sseLiveTransport.ts'

export interface FallbackLiveTransportOptions {
  /** SSE만의 실패가 연속 이만큼이면 폴링으로 */
  sseFailuresToPoll?: number
  /** 폴링 중 SSE를 다시 시도하는 간격(ms) */
  retrySseMs?: number
  sse?: LiveTransport & { readonly snapshotInStream?: boolean; readonly headersReceived?: boolean }
  poll?: LiveTransport
  sseOptions?: SseLiveTransportOptions
  pollOptions?: PollLiveTransportOptions
  setTimeout?: (fn: () => void, ms: number) => unknown
  clearTimeout?: (h: unknown) => void
}

export const SSE_FAILURES_TO_POLL = 3
export const RETRY_SSE_MS = 60_000

/** 스트림이 열린 뒤 메시지 없이 끝난 것을 SSE만의 실패로 보는 이유들(그 밖: http-503 · network 등은 서버 · 네트워크 문제) */
const SSE_ONLY_REASONS = new Set(['eof', 'not-event-stream'])

export type LiveTransportMode = 'sse' | 'poll'

export class FallbackLiveTransport implements LiveTransport {
  private readonly sse: LiveTransport & { readonly snapshotInStream?: boolean; readonly headersReceived?: boolean }
  private readonly poll: LiveTransport
  private readonly failuresToPoll: number
  private readonly retrySseMs: number
  private readonly setTimer: (fn: () => void, ms: number) => unknown
  private readonly clearTimer: (h: unknown) => void
  private _mode: LiveTransportMode = 'sse'
  /** 연속된 SSE만의 실패 수 */
  private sseFailures = 0
  /** 폴링 중 1분 뒤 SSE를 다시 시도하는 중 — 이때 SSE만의 실패 한 번이면 바로 폴링으로 돌아간다 */
  private probing = false
  /** 지금 연결이 어느 전송으로 열렸는지 */
  private openedWith: LiveTransportMode = 'sse'
  private retryTimer: unknown = null
  /** 진단: 폴링으로 넘어간 · SSE로 돌아온 횟수 */
  readonly stats = { toPoll: 0, toSse: 0 }

  constructor(options: FallbackLiveTransportOptions = {}) {
    this.sse = options.sse ?? new SseLiveTransport({ snapshotInStream: true, ...options.sseOptions })
    this.poll = options.poll ?? new PollLiveTransport(options.pollOptions)
    this.failuresToPoll = options.sseFailuresToPoll ?? SSE_FAILURES_TO_POLL
    this.retrySseMs = options.retrySseMs ?? RETRY_SSE_MS
    this.setTimer = options.setTimeout ?? ((fn, ms) => setTimeout(fn, ms))
    this.clearTimer = options.clearTimeout ?? ((h) => clearTimeout(h as ReturnType<typeof setTimeout>))
  }

  /** 지금 쓰는 전송 */
  get mode(): LiveTransportMode {
    return this._mode
  }

  /** LiveFeed 가 다시 맞출 때 스트림째 다시 열지 정한다 — 지금 연결의 전송을 따른다 */
  get snapshotInStream(): boolean {
    return this.openedWith === 'sse' && !!this.sse.snapshotInStream
  }

  open(handlers: { message(m: LiveStreamMessage): void; closed(reason: string): void }): { close(): void } {
    this.clearTimer(this.retryTimer)
    this.retryTimer = null
    const mode = this._mode
    this.openedWith = mode
    if (mode === 'poll') {
      const conn = this.poll.open(handlers)
      // 폴링이 잘 되는 동안에는 끊길 일이 없으니, 1분 뒤 이 연결을 닫고 SSE로 다시 연다(LiveFeed 재연결 경로 — Snapshot부터)
      this.retryTimer = this.setTimer(() => {
        this.retryTimer = null
        this._mode = 'sse'
        this.probing = true
        this.stats.toSse++
        conn.close()
        handlers.closed('retry-sse')
      }, this.retrySseMs)
      return {
        close: () => {
          this.clearTimer(this.retryTimer)
          this.retryTimer = null
          conn.close()
        },
      }
    }
    let messages = 0
    let ended = false
    const end = (sseOnly: boolean) => {
      if (ended) return
      ended = true
      if (messages > 0) {
        this.sseFailures = 0
        this.probing = false
      } else if (sseOnly) this.noteSseFailure()
      // 다시 시도했는데 서버 · 네트워크 문제로 실패: 폴링이 되던 상태이므로 폴링으로 돌아간다
      else if (this.probing) this.backToPoll()
    }
    const conn = this.sse.open({
      message: (m) => {
        messages++
        this.sseFailures = 0
        this.probing = false
        handlers.message(m)
      },
      closed: (reason) => {
        end(SSE_ONLY_REASONS.has(reason))
        handlers.closed(reason)
      },
    })
    return {
      close: () => {
        // 화면이 닫음: 하트비트 끊김 · 다시 맞추기 · 정지. 메시지가 하나도 없었으면(스트림은 열렸는데 아무것도 안 옴) SSE만의 실패로 센다.
        // Snapshot도 오지 않은 경우이므로 프록시가 응답을 모아 두는 경우가 여기다
        end(this.sseOpened)
        conn.close()
      },
    }
  }

  async snapshot(signal: AbortSignal): Promise<LiveSnapshot> {
    return this.openedWith === 'poll' ? this.poll.snapshot(signal) : this.sse.snapshot(signal)
  }

  /** SSE 응답 헤더를 받아 스트림이 열렸는지(열리지도 않은 실패는 서버 · 네트워크 문제로 본다) */
  private get sseOpened(): boolean {
    return this.sse.headersReceived === true
  }

  private noteSseFailure() {
    this.sseFailures++
    if (this._mode === 'sse' && (this.probing || this.sseFailures >= this.failuresToPoll)) this.backToPoll()
  }

  private backToPoll() {
    this._mode = 'poll'
    this.sseFailures = 0
    this.probing = false
    this.stats.toPoll++
  }
}
