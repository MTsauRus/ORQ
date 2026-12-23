// DSH-530 공통 요청 계층(브라우저 기본 fetch 위). 조회 API · 맵 · 시뮬레이터 실행기 호출이 모두 여기를 지난다.
// - 쿼리 인코딩 · JSON 본문 · 오류 본문({error, message}) 해석 · 시간 제한(기본 30초) · 호출자 취소를 한곳에서 처리한다.
// - 오류는 ApiError 하나로 던진다(kind로 http · timeout · network · aborted · parse 구분). 응답 검사기(validate)가 던진 오류는 그대로 둔다.
// - GET만: 네트워크 오류 · 502 · 503 · 504면 최대 2번 다시 보낸다(0.3초 · 1초, Retry-After 5초 이하면 그 값). 취소 · 시간 초과는 다시 보내지 않는다.
// - GET만: 같은 URL을 받는 중이면 그 요청을 나눠 쓴다. 한 호출자의 취소는 그 호출자만 거절하고, 모두 취소하면 공통 요청도 멈춘다.
// 실시간 위치 스트림(map/position/*)은 자기 fetch 스트림을 쓰므로 여기를 지나지 않는다.
// 런타임 import 없음 — Node 검사 스크립트(scripts/check-http-client.ts)가 이 파일을 그대로 부른다.

export type HttpMethod = 'GET' | 'POST' | 'PUT' | 'PATCH' | 'DELETE'

/** 쿼리 값. undefined는 빼고, 배열은 같은 키를 반복한다(a=1&a=2) */
export type QueryValue = string | number | boolean | readonly string[] | undefined
export type Query = Readonly<Record<string, QueryValue>>

/**
 * http: 서버(또는 프록시)가 오류 상태로 답함 · timeout: 시간 제한 초과 · network: 응답을 못 받음(연결 실패 등)
 * aborted: 호출자가 취소함 · parse: 성공 응답이 JSON이 아님
 */
export type ApiErrorKind = 'http' | 'timeout' | 'network' | 'aborted' | 'parse'

export class ApiError extends Error {
  /** HTTP 상태. 응답을 받지 못했으면(timeout · network · aborted) 0 */
  readonly status: number
  /** 서버 오류 코드(본문 error). 없으면 HTTP_<상태> · TIMEOUT · NETWORK_ERROR · ABORTED · INVALID_JSON */
  readonly code: string
  readonly kind: ApiErrorKind
  /** 오류 응답 본문(JSON일 때만). 실행기 SimApiError가 추가 필드(retryAfterSec 등)를 읽는다 */
  readonly body: unknown

  constructor(status: number, code: string, message: string, kind: ApiErrorKind = 'http', options: { body?: unknown; cause?: unknown } = {}) {
    super(message, options.cause === undefined ? undefined : { cause: options.cause })
    this.status = status
    this.code = code
    this.kind = kind
    this.body = options.body
    // 취소는 기존 호출자의 e.name === 'AbortError' 검사에 그대로 걸리게 한다
    this.name = kind === 'aborted' ? 'AbortError' : kind === 'timeout' ? 'TimeoutError' : 'ApiError'
  }
}

export const DEFAULT_TIMEOUT_MS = 30_000
/** GET 재시도 간격(첫 재시도 · 두 번째 재시도). 길이가 최대 재시도 횟수 */
export const DEFAULT_RETRY_DELAYS_MS: readonly number[] = [300, 1_000]
/** Retry-After가 이보다 길면 다시 보내지 않는다(초) */
const MAX_RETRY_AFTER_SEC = 5
const RETRY_STATUSES = new Set([502, 503, 504])

export interface RequestOptions<T = unknown> {
  /** 기본: body가 있으면 POST, 없으면 GET */
  method?: HttpMethod
  /** 같은 출처 경로. 이미 쿼리가 붙어 있으면 query를 &로 잇는다 */
  path: string
  query?: Query
  /** JSON으로 보낸다(Content-Type: application/json) */
  body?: unknown
  /** 호출자 취소 */
  signal?: AbortSignal
  /** 재시도 · 대기를 포함한 전체 시간 제한. 기본 30초 */
  timeoutMs?: number
  /** 응답 검사 · 변환. 던진 오류는 그대로 호출자에게 간다 */
  validate?: (value: unknown) => T
  /** GET 재시도(기본 true). GET이 아니면 무시 */
  retry?: boolean
  /** 재시도 간격(기본 0.3초 · 1초) — 검사 스크립트가 짧게 줄인다 */
  retryDelaysMs?: readonly number[]
  /** 받는 중인 같은 GET 나눠 쓰기(기본 true). 공유 요청의 시간 제한 · 재시도 · 캐시 설정은 처음 부른 호출자 것을 따른다 */
  dedupe?: boolean
  /** fetch cache 모드(맵은 no-store) */
  cache?: RequestCache
  headers?: Readonly<Record<string, string>>
}

/** 성공 응답(본문은 글자 그대로 — 호출자마다 따로 JSON으로 읽어 결과 객체를 나눠 갖지 않게) */
interface RawResponse {
  status: number
  text: string
}

export function buildUrl(path: string, query?: Query): string {
  if (!query) return path
  const params = new URLSearchParams()
  for (const [key, value] of Object.entries(query)) {
    if (value === undefined) continue
    if (Array.isArray(value)) for (const item of value as readonly string[]) params.append(key, item)
    else params.append(key, String(value))
  }
  const qs = params.toString()
  if (!qs) return path
  return `${path}${path.includes('?') ? '&' : '?'}${qs}`
}

export function request<T = unknown>(opts: RequestOptions<T>): Promise<T> {
  const method = opts.method ?? (opts.body === undefined ? 'GET' : 'POST')
  const url = buildUrl(opts.path, opts.query)
  const signal = opts.signal
  if (signal?.aborted) return Promise.reject(abortedError(signal.reason))
  const raw = method === 'GET' && opts.dedupe !== false ? joinShared(url, opts, signal) : send(url, method, opts, signal)
  return raw.then((r) => decode(r, opts.validate))
}

function decode<T>(raw: RawResponse, validate: ((value: unknown) => T) | undefined): T {
  let value: unknown
  if (raw.status === 204 || raw.text === '') value = undefined
  else {
    try {
      value = JSON.parse(raw.text)
    } catch (cause) {
      throw new ApiError(raw.status, 'INVALID_JSON', '응답이 JSON 형식이 아닙니다', 'parse', { cause })
    }
  }
  return validate ? validate(value) : (value as T)
}

// ---------------------------------------------------------------- 같은 GET 나눠 쓰기

interface SharedRequest {
  promise: Promise<RawResponse>
  controller: AbortController
  /** 아직 결과를 기다리는 호출자 수 */
  waiters: number
  settled: boolean
}

/** 받는 중인 GET(URL별). 끝나면(성공 · 실패) 지운다 — 결과를 캐시하지 않는다 */
const inflight = new Map<string, SharedRequest>()

function joinShared(url: string, opts: RequestOptions<unknown>, signal: AbortSignal | undefined): Promise<RawResponse> {
  let entry = inflight.get(url)
  if (!entry) {
    const controller = new AbortController()
    const mine: SharedRequest = { promise: send(url, 'GET', opts, controller.signal), controller, waiters: 0, settled: false }
    const settle = () => {
      mine.settled = true
      if (inflight.get(url) === mine) inflight.delete(url)
    }
    mine.promise.then(settle, settle)
    inflight.set(url, mine)
    entry = mine
  }
  const shared = entry
  shared.waiters++
  return new Promise<RawResponse>((resolve, reject) => {
    let done = false
    const leave = () => {
      if (done) return false
      done = true
      shared.waiters--
      signal?.removeEventListener('abort', onAbort)
      return true
    }
    const onAbort = () => {
      if (!leave()) return
      reject(abortedError(signal?.reason))
      // 마지막 호출자가 떠나면 공통 요청을 멈추고 지운다(다음 호출은 새로 보낸다)
      if (shared.waiters === 0 && !shared.settled) {
        if (inflight.get(url) === shared) inflight.delete(url)
        shared.controller.abort()
      }
    }
    signal?.addEventListener('abort', onAbort, { once: true })
    shared.promise.then(
      (v) => {
        if (leave()) resolve(v)
      },
      (e: unknown) => {
        if (leave()) reject(e)
      },
    )
  })
}

// ---------------------------------------------------------------- 보내기 · 재시도

/** 오류 응답의 Retry-After(초). 숫자가 아니면(HTTP 날짜 등) 없는 것으로 본다 */
const retryAfterOf = new WeakMap<ApiError, number>()

async function send(url: string, method: HttpMethod, opts: RequestOptions<unknown>, external: AbortSignal | undefined): Promise<RawResponse> {
  const deadline = withDeadline(external, opts.timeoutMs ?? DEFAULT_TIMEOUT_MS)
  const fail = (cause: unknown): ApiError => {
    if (external?.aborted) return abortedError(external.reason)
    if (deadline.timedOut()) return new ApiError(0, 'TIMEOUT', '응답 시간이 초과됐습니다', 'timeout', { cause })
    return new ApiError(0, 'NETWORK_ERROR', '서버에 연결하지 못했습니다', 'network', { cause })
  }
  const headers: Record<string, string> = { ...opts.headers }
  if (opts.body !== undefined) headers['Content-Type'] = 'application/json'
  const init: RequestInit = {
    method,
    headers,
    body: opts.body === undefined ? undefined : JSON.stringify(opts.body),
    signal: deadline.signal,
  }
  if (opts.cache) init.cache = opts.cache
  const delays = method === 'GET' && opts.retry !== false ? (opts.retryDelaysMs ?? DEFAULT_RETRY_DELAYS_MS) : []
  try {
    for (let attempt = 0; ; attempt++) {
      try {
        return await attemptOnce(url, init, fail)
      } catch (e) {
        const wait = attempt < delays.length ? retryWait(e, delays[attempt]) : null
        if (wait === null) throw e
        await sleep(wait, deadline.signal).catch((cause: unknown) => {
          throw fail(cause)
        })
      }
    }
  } finally {
    deadline.dispose()
  }
}

async function attemptOnce(url: string, init: RequestInit, fail: (cause: unknown) => ApiError): Promise<RawResponse> {
  let res: Response
  try {
    res = await fetch(url, init)
  } catch (cause) {
    throw fail(cause)
  }
  if (!res.ok) throw await httpError(res, init.signal, fail)
  try {
    return { status: res.status, text: await res.text() }
  } catch (cause) {
    throw fail(cause)
  }
}

/** 오류 응답 → ApiError. 본문이 {error, message} JSON이면 그 값을, 아니면(프록시 502 등) 상태 코드만 */
async function httpError(res: Response, signal: AbortSignal | null | undefined, fail: (cause: unknown) => ApiError): Promise<ApiError> {
  let code = `HTTP_${res.status}`
  let message = res.statusText || '요청이 실패했습니다'
  let body: unknown
  try {
    body = JSON.parse(await res.text())
    if (body && typeof body === 'object') {
      const o = body as { error?: unknown; message?: unknown }
      if (typeof o.error === 'string') code = o.error
      if (typeof o.message === 'string') message = o.message
    }
  } catch (cause) {
    // 본문을 읽다가 취소 · 시간 초과면 그쪽으로 알린다. 그 밖(JSON 아님)은 상태 코드만 보여 준다.
    if (signal?.aborted) return fail(cause)
    body = undefined
  }
  const err = new ApiError(res.status, code, message, 'http', { body })
  const retryAfter = res.headers.get('Retry-After')
  if (retryAfter !== null && /^\s*\d+\s*$/.test(retryAfter)) retryAfterOf.set(err, Number(retryAfter))
  return err
}

/** 다시 보낼 때까지 기다릴 시간(ms). 다시 보내지 않으면 null */
function retryWait(e: unknown, backoffMs: number): number | null {
  if (!(e instanceof ApiError)) return null
  if (e.kind === 'network') return backoffMs
  if (e.kind !== 'http' || !RETRY_STATUSES.has(e.status)) return null
  const after = retryAfterOf.get(e)
  if (after === undefined) return backoffMs
  return after <= MAX_RETRY_AFTER_SEC ? after * 1_000 : null
}

function sleep(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal.aborted) return reject(signal.reason)
    const onAbort = () => {
      clearTimeout(timer)
      reject(signal.reason)
    }
    const timer = setTimeout(() => {
      signal.removeEventListener('abort', onAbort)
      resolve()
    }, ms)
    signal.addEventListener('abort', onAbort, { once: true })
  })
}

/** 호출자 취소. cause에 취소 사유(signal.reason)를 남긴다 */
function abortedError(cause: unknown): ApiError {
  return new ApiError(0, 'ABORTED', '요청이 취소됐습니다', 'aborted', { cause })
}

// ---------------------------------------------------------------- 시간 제한 + 호출자 취소 합치기

interface Deadline {
  signal: AbortSignal
  timedOut(): boolean
  dispose(): void
}

/**
 * 호출자 signal과 시간 제한을 합친 signal. AbortSignal.any · AbortSignal.timeout을 쓰고,
 * 없는 브라우저(Safari 17.4 · Chrome 116 미만 — Vite 기본 빌드 대상에 들어감)는 AbortController · setTimeout으로 대신한다.
 */
function withDeadline(external: AbortSignal | undefined, timeoutMs: number): Deadline {
  const cleanups: (() => void)[] = []
  let timeoutSignal: AbortSignal
  if (typeof AbortSignal.timeout === 'function') {
    timeoutSignal = AbortSignal.timeout(timeoutMs)
  } else {
    const ctrl = new AbortController()
    const timer = setTimeout(() => ctrl.abort(new DOMException('요청 시간이 초과됐습니다', 'TimeoutError')), timeoutMs)
    cleanups.push(() => clearTimeout(timer))
    timeoutSignal = ctrl.signal
  }
  const signals = external ? [external, timeoutSignal] : [timeoutSignal]
  let signal: AbortSignal
  if (signals.length === 1) signal = timeoutSignal
  else if (typeof AbortSignal.any === 'function') signal = AbortSignal.any(signals)
  else {
    const ctrl = new AbortController()
    for (const s of signals) {
      if (s.aborted) {
        ctrl.abort(s.reason)
        break
      }
      const onAbort = () => ctrl.abort(s.reason)
      s.addEventListener('abort', onAbort, { once: true })
      cleanups.push(() => s.removeEventListener('abort', onAbort))
    }
    signal = ctrl.signal
  }
  return {
    signal,
    timedOut: () => timeoutSignal.aborted,
    dispose: () => {
      for (const fn of cleanups) fn()
    },
  }
}

/** 검사 스크립트용: 받는 중인 공유 GET 수 */
export function inflightCount(): number {
  return inflight.size
}
