// DSH-531 3D 견학 실시간 위치 워커. SSE 수신 · 해석 · 표시 지연 · 위치 계산(LiveSession — 전체 관제와 같은 공용 모듈)을 화면 밖 스레드에서 하고,
// 화면에는 초당 FPS 번 차량 자리만 숫자 배열로 넘긴다(옮김 — 복사 없음). 대수가 많은 위치 이벤트를 메인 스레드에서
// 처리하면 화면 프레임이 떨어진다.
//
// 받는 메시지: { type: 'start', map: RailMap } · { type: 'stop' }
// 보내는 메시지: { type: 'frame', idsVersion, ids?, buf } — buf = Float64Array(차량 수 × STRIDE): [자리 종류(0 노드 · 1 링크), 노드 또는 링크, offset(mm),
//   진행 링크(-1 없음), 운행 상태 번호] · { type: 'state', feed }(연결 상태가 바뀔 때)
import { indexRailMap } from '../railMapIndex.ts'
import type { RailMap } from '../../http/types/map.ts'
import { LiveSession, type LiveSource } from '../position/liveSession.ts'
import type { MotionState } from '../position/model.ts'

export const STRIDE = 5
export const STATES: readonly MotionState[] = ['moving', 'stopped', 'waiting', 'offline', 'unknown']
const FPS = 30

export type WorkerIn = { type: 'start'; map: RailMap } | { type: 'stop' }
/**
 * 이재 호이스트 한 건: [차량, 실제 호이스트 mm(NaN 없음), 목표 mm(NaN 없음), 발생 시각(ms, 서버 시계)].
 * 표시 지연이 켜져 있으면 위치와 같은 화면 시각에 꺼내 보낸다(LiveFeed.onHoist). 받는 쪽은 한 묶음 안 발생 시각 차이를 도착 시각에 되살린다
 * (liveWorkerClient.ts hoistArrivals) — 묶음으로 몰려 와도 이재 끝 판정(로그 간격)이 실제 간격을 본다
 */
export type HoistItem = [string, number, number, number]
export type WorkerOut =
  | { type: 'frame'; idsVersion: number; ids?: string[]; buf: Float64Array; at: number }
  | { type: 'hoist'; items: HoistItem[] }
  | { type: 'state'; feed: string }
  | { type: 'error'; message: string }

// 출처 고르기는 화면(useLiveVehicles)과 같은 규칙 — 운영 빌드는 실시간 API, 개발 서버만 VITE_LIVE_MOCK 으로 바꾼다
const devChoice = import.meta.env.DEV ? import.meta.env.VITE_LIVE_MOCK : undefined
async function loadSource(): Promise<LiveSource | null> {
  if (devChoice === '1') return (await import('../position/devLiveSource.ts')).devLiveSource
  if (devChoice === 'sse') return (await import('../position/devSseLiveSource.ts')).devSseLiveSource
  if (devChoice === 'gen') return (await import('../position/devSseLiveSource.ts')).devGenLiveSource
  if (devChoice === 'off') return null
  return (await import('../position/apiLiveSource.ts')).apiLiveSource
}

let session: LiveSession | null = null
let timer: ReturnType<typeof setInterval> | null = null
let ids: string[] = []
let idsVersion = 0
let lastFeed = ''
let hoists: HoistItem[] = []
const post = (m: WorkerOut, transfer: Transferable[] = []) => (self as unknown as Worker).postMessage(m, transfer)

function tick() {
  if (!session) return
  if (session.state !== lastFeed) {
    lastFeed = session.state
    post({ type: 'state', feed: lastFeed })
  }
  const positions = session.positions()
  const n = positions.length
  let same = n === ids.length
  for (let i = 0; same && i < n; i++) same = positions[i].vehicleId === ids[i]
  if (!same) {
    ids = positions.map((p) => p.vehicleId)
    idsVersion++
  }
  const buf = new Float64Array(n * STRIDE)
  for (let i = 0; i < n; i++) {
    const p = positions[i]
    const o = i * STRIDE
    if ('link' in p.place) {
      buf[o] = 1
      buf[o + 1] = p.place.link
      buf[o + 2] = p.place.offset
    } else {
      buf[o] = 0
      buf[o + 1] = p.place.node
      buf[o + 2] = 0
    }
    buf[o + 3] = p.headingLink ?? -1
    buf[o + 4] = Math.max(0, STATES.indexOf(p.state))
  }
  post({ type: 'frame', idsVersion, ids: same ? undefined : ids, buf, at: performance.now() }, [buf.buffer])
  if (hoists.length) {
    post({ type: 'hoist', items: hoists })
    hoists = []
  }
}

self.onmessage = async (e: MessageEvent<WorkerIn>) => {
  const m = e.data
  if (m.type === 'stop') {
    if (timer) clearInterval(timer)
    timer = null
    session?.close()
    session = null
    return
  }
  try {
    const source = await loadSource()
    if (!source) return
    const index = indexRailMap(m.map)
    session = new LiveSession(`worker:${source.key}`, index, source, {})
    session.feed.onHoist = (h) => {
      // 표시 지연이 켜져 있으면 위치와 같은 화면 시각(발생 시각 ≤ 보여 주는 시각)에 불린다 — 다음 tick에 프레임과 함께 보낸다
      hoists.push([h.deviceId, h.hoistMm ?? Number.NaN, h.hoistTargetMm ?? Number.NaN, h.eventTime])
      if (hoists.length > 5000) hoists.splice(0, hoists.length - 5000)
    }
    timer = setInterval(tick, 1000 / FPS)
  } catch (err) {
    post({ type: 'error', message: err instanceof Error ? err.message : String(err) })
  }
}
