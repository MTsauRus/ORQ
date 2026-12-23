// DSH-514 실시간 위치 공통 세션. 전체 관제의 2D · 3D 지도가 수신 연결(LiveFeed) · 위치 계산(LiveTracker) · 선택 차량을 하나로 나눠 쓴다.
// 탭을 바꾸면 지도 컴포넌트가 빠졌다 다시 생기므로(3D는 처음 열 때 코드를 받는 동안 비어 있다), 연결은 화면이 아니라 여기서 쓰는 화면 수로 관리한다:
// 처음 붙을 때 연결하고, 마지막 화면이 떠나도 유예 시간(기본 15초) 동안 살려 두었다가 그래도 아무도 없으면 끊는다.
// 같은 틱 안의 다시 마운트(React StrictMode)와 탭 전환은 같은 연결에 다시 붙는다 — 연결 · Snapshot 요청이 늘지 않는다.
// 전송(LiveTransport)과 시계(LiveClock)는 주입한다(Node 시험은 가짜 서버 · 가짜 시계). 런타임 import는 같은 폴더 순수 모듈만.
import { LiveFeed, systemClock, type LiveClock, type LiveFeedConfig, type LiveFeedState, type LiveTransport } from './liveFeed.ts'
import type { ControlState } from '../../devices/controlState.ts'
import type { DisplayDelayConfig } from './displayDelay.ts'
import type { LiveConfig, LivePosition } from './live.ts'
import type { RailMapIndex } from '../railMapIndex.ts'

/** 실시간 데이터 출처. 실제 서버 API가 생기면 이 모양의 출처 하나만 더하면 된다 */
export interface LiveSource {
  /** 출처 구분(세션 키에 들어간다) */
  key: string
  /** 지어낸 차량(개발용 가짜 서버)인지 — 화면이 운영 데이터처럼 보이지 않게 표시한다 */
  mock?: boolean
  /**
   * 차량 ID가 로그의 device_id와 같은 장비를 가리키는지. 실제 실시간 API는 계약상 같다(liveContract: deviceId = 로그 장비 ID).
   * 가짜 서버는 ID를 지어내므로 false — 같은 문자열의 저장 로그를 그 차량 로그로 이어 붙이지 않는다
   */
  logsLinked?: boolean
  /**
   * 표시 지연(displayDelay.ts). 없으면 실제 출처(mock 아님)는 자동(도착 지연의 p95 + 여유, 최대 5초), 가짜 출처는 끔 —
   * 가짜 서버는 수집 지연이 없어 늦출 이유가 없다
   */
  display?: Partial<DisplayDelayConfig>
  /** 이 맵으로 연결을 만든다. dispose는 세션이 끝날 때 한 번 부른다(가짜 서버 타이머 정리 등) */
  create(index: RailMapIndex): { transport: LiveTransport; dispose?(): void }
}

export interface LiveSessionOptions {
  clock?: LiveClock
  /** 마지막 화면이 떠난 뒤 연결을 유지하는 시간(ms) */
  graceMs?: number
  feed?: Partial<LiveFeedConfig>
  tracker?: Partial<LiveConfig>
  /** 출처 설정보다 우선하는 표시 지연(시험용) */
  display?: Partial<DisplayDelayConfig>
}

export const LIVE_SESSION_GRACE_MS = 15_000

export class LiveSession {
  readonly key: string
  readonly index: RailMapIndex
  readonly source: LiveSource
  readonly feed: LiveFeed
  private readonly dispose?: () => void
  private readonly clock: LiveClock
  private refs = 0
  private releaseTimer: unknown = null
  private lastT = Number.NaN
  private lastPositions: LivePosition[] = []
  private closed = false

  constructor(key: string, index: RailMapIndex, source: LiveSource, options: LiveSessionOptions) {
    this.key = key
    this.index = index
    this.source = source
    this.clock = options.clock ?? systemClock
    const { transport, dispose } = source.create(index)
    this.dispose = dispose
    const display = options.display ?? source.display ?? (source.mock ? undefined : { mode: 'auto' as const })
    this.feed = new LiveFeed(index, transport, { clock: this.clock, feed: options.feed, tracker: options.tracker, display })
    this.feed.start()
  }

  /** 쓰는 화면 수 */
  get users(): number {
    return this.refs
  }

  get state(): LiveFeedState {
    return this.feed.state
  }

  get isClosed(): boolean {
    return this.closed
  }

  /**
   * 지금(서버 시각 추정) 위치. 같은 시각이면 계산하지 않고 지난 결과를 그대로 돌려준다(같은 프레임에 여러 화면이 불러도 한 번).
   * 연결이 끊기거나 다시 맞추는 중에도 마지막으로 맞춘 상태로 계산한다 — 계산기가 예측 상한 뒤로는 멈추고, 오래 소식이 없으면 무수신으로 표시한다.
   */
  positions(t: number = this.feed.serverNow()): LivePosition[] {
    if (t !== this.lastT) {
      this.lastT = t
      this.lastPositions = this.feed.positionsAt(t)
    }
    return this.lastPositions
  }

  /** @internal sessions만 부른다 */
  retain() {
    this.refs++
    if (this.releaseTimer !== null) {
      this.clock.clearTimeout(this.releaseTimer)
      this.releaseTimer = null
    }
  }

  /** @internal */
  releaseAfter(graceMs: number, onClose: () => void) {
    this.refs = Math.max(0, this.refs - 1)
    if (this.refs > 0 || this.releaseTimer !== null) return
    this.releaseTimer = this.clock.setTimeout(() => {
      this.releaseTimer = null
      if (this.refs === 0) onClose()
    }, graceMs)
  }

  /** @internal 연결을 끊고 출처를 정리한다 */
  close() {
    if (this.closed) return
    this.closed = true
    if (this.releaseTimer !== null) this.clock.clearTimeout(this.releaseTimer)
    this.releaseTimer = null
    this.feed.stop()
    this.dispose?.()
  }
}

const sessions = new Map<string, LiveSession>()
/** 가장 최근에 화면이 붙은 세션(상세 화면이 같은 연결 · 위치를 읽는다) */
let lastAcquired: LiveSession | null = null

/** 지금 쓰는 세션(없거나 끊겼으면 null) — 지도와 같은 세션을 읽어 연결을 더 만들지 않는다 */
export function activeLiveSession(): LiveSession | null {
  return lastAcquired && !lastAcquired.isClosed ? lastAcquired : null
}

/** 세션 키: 출처 + 맵 식별자(같은 맵 파일이면 화면마다 맵 객체가 달라도 같은 세션) */
export function liveSessionKey(index: RailMapIndex, source: LiveSource): string {
  return `${source.key}|${index.map.source.sha256}|${index.map.source.modifiedAt}`
}

/**
 * 세션에 붙는다. 같은 출처 · 같은 맵이면 이미 있는 세션(연결 하나)을 나눠 쓰고, 없으면 만들어 연결한다.
 * 돌려받은 release()를 화면이 떠날 때 한 번 부른다(두 번 불러도 한 번만 센다).
 */
export function acquireLiveSession(index: RailMapIndex, source: LiveSource, options: LiveSessionOptions = {}): { session: LiveSession; release(): void } {
  const key = liveSessionKey(index, source)
  let session = sessions.get(key)
  if (!session || session.isClosed) {
    session = new LiveSession(key, index, source, options)
    sessions.set(key, session)
  }
  session.retain()
  lastAcquired = session
  const mine = session
  let released = false
  return {
    session: mine,
    release() {
      if (released) return
      released = true
      mine.releaseAfter(options.graceMs ?? LIVE_SESSION_GRACE_MS, () => {
        mine.close()
        if (sessions.get(key) === mine) sessions.delete(key)
      })
    },
  }
}

/** 모든 세션을 바로 끊는다(페이지를 떠날 때 · 시험 정리) */
export function closeAllLiveSessions(): void {
  for (const s of sessions.values()) s.close()
  sessions.clear()
}

/** 지금 열려 있는 세션 수(시험 · 점검용) */
export function liveSessionCount(): number {
  return sessions.size
}

// 선택한 차량 = OHT 상세 관제 화면(D안 단일 화면). 2D · 3D 탭과 상세 화면이 같은 상태를 쓰도록 화면 밖에 하나 둔다(탭을 바꿔도 유지).
// 흐름: 지도에서 차량을 누름 → 바로 상세 화면(지도 영역을 덮음) → '전체 맵으로 돌아가기' · Esc(select(null)) → 전체 관제 지도,
// 지도는 방금 본 차량의 최신 위치로 옮겨 간다(useLiveVehicles). 상세 화면이 덮는 동안 지도는 마운트된 채 그리기만 멈춘다.
export interface LiveDetailState {
  /** 상세 화면에 보이는 차량(없으면 전체 관제 지도) */
  vehicleId: string | null
}

let detail: LiveDetailState = { vehicleId: null }
const selectionListeners = new Set<() => void>()

export function getLiveDetail(): LiveDetailState {
  return detail
}

export function getSelectedLiveVehicle(): string | null {
  return detail.vehicleId
}

/** 차량 고르기(상세 화면으로) · null이면 상세 화면을 닫고 전체 관제 지도로. 같은 값이면 알리지 않는다 */
export function setSelectedLiveVehicle(id: string | null): void {
  if (id === detail.vehicleId) return
  detail = { vehicleId: id }
  for (const fn of selectionListeners) fn()
}

// DSH-524 전체 관제 상태 필터(이상 · 주행 · 구간 대기 · 무수신): 지도(2D · 3D)에 그 관제 상태로 보이는 차량만 그린다(null = 모두).
// useLiveVehicles 프레임 루프가 지도 색과 같은 기준(motionCounts.filterByControl)으로 매 프레임 거른다 — 색과 필터가 어긋나지 않게.
// 상세로 고른 차량은 그 상태가 아니어도 그린다(돌아왔을 때 그 차량으로 옮겨 가야 하므로).
let mapState: ControlState | null = null

export function setMapStateFilter(state: ControlState | null): void {
  mapState = state
}

export function getMapStateFilter(): ControlState | null {
  return mapState
}

// DSH-524 지도 OHT 색 = 관제 상태(이상 · 정상 · 무수신): 전체 관제 화면이 장비 상태 API 응답으로 정하고 지도(전체 · 상세 확대)가 매 프레임 읽는다.
// null 이면(전체 관제 밖 — 맵 정보 · 재생) 운행 상태 색. 맵에는 장비 상태 목록의 장비가 모두 들어 있고(판정 없으면 unknown),
// 맵에 없는 차량(5분 넘게 조용해 목록에서 빠진 장비)은 지도가 그리지 않는다(FIX-1112 · motionCounts.listedOnly)
let mapControl: ReadonlyMap<string, ControlState | 'unknown'> | null = null

export function setMapControlStates(states: ReadonlyMap<string, ControlState | 'unknown'> | null): void {
  mapControl = states
}

export function getMapControlStates(): ReadonlyMap<string, ControlState | 'unknown'> | null {
  return mapControl
}

// DSH-524 기기 검색 → 지도에서 그 차량을 확대해 따라가기. 검색 칸(전체 관제 도구 줄)과 지도(2D · 3D 중 떠 있는 쪽)가 서로 모르므로
// 요청 하나를 여기 둔다. 지도가 아직 준비 전이면 준비되는 대로 가져간다. 새 요청이 오면 앞 요청은 false 로 끝난다.
type MapFocusRequest = { id: string; resolve(ok: boolean): void }
let mapFocus: MapFocusRequest | null = null
const mapFocusListeners = new Set<() => void>()

/** 지도에 그 차량으로 옮겨 따라가기를 부탁한다. 지도가 그 차량 위치를 찾으면 true, 못 찾거나 다른 요청에 밀리면 false */
export function requestMapFocus(id: string): Promise<boolean> {
  mapFocus?.resolve(false)
  return new Promise<boolean>((resolve) => {
    mapFocus = { id, resolve }
    for (const fn of mapFocusListeners) fn()
  })
}

/** 지도가 기다리는 요청을 가져간다(가져가면 비운다) */
export function takeMapFocus(): MapFocusRequest | null {
  const r = mapFocus
  mapFocus = null
  return r
}

export function subscribeMapFocus(fn: () => void): () => void {
  mapFocusListeners.add(fn)
  return () => mapFocusListeners.delete(fn)
}

// 지도 그리기 멈춤: 상세 화면이 실제로 지도를 덮고 있는 동안만(상세 화면이 덮을 때 켜고 걷을 때 끈다 — 화면 코드를 받지 못해
// 덮개가 없으면 지도가 멈추지 않게 선택 상태와 따로 둔다). 수신(LiveFeed) · 세션은 그대로이고 지도에 위치를 넘기는 것만 멈춘다.
let mapCovered = false

/** 상세 화면이 지도를 덮음(true) · 걷음(false) */
export function setLiveMapCovered(covered: boolean): void {
  mapCovered = covered
}

/** 지도 그리기를 멈출지(useLiveVehicles 프레임 루프가 매 프레임 읽는다) */
export function liveMapDrawPaused(): boolean {
  return mapCovered
}

export function subscribeSelectedLiveVehicle(fn: () => void): () => void {
  selectionListeners.add(fn)
  return () => {
    selectionListeners.delete(fn)
  }
}
