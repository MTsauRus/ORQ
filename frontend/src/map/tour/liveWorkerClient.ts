// DSH-531 3D 견학 실시간 위치 워커(liveWorker.ts)를 띄우고, 받은 숫자 배열을 화면이 쓰는 차량 자리 객체로 되돌린다(객체는 차량마다 다시 쓴다).
import type { RailMap } from '../../http/types/map.ts'
import type { MapPlace, VehiclePosition } from '../position/model.ts'
import { STATES, STRIDE, type HoistItem, type WorkerIn, type WorkerOut } from './liveWorker.ts'

/** 한 묶음 안에서 앞 이벤트를 이만큼(ms)보다 더 앞당기지 않는다(다시 맞춤 등으로 크게 밀린 묶음) */
const HOIST_SPREAD_MAX_MS = 1000

/**
 * 워커가 보낸 호이스트 묶음의 각 건을 받은 것으로 칠 시각(now = performance.now 기준). 묶음에서 가장 늦은 발생 시각 = now,
 * 앞선 건은 발생 시각 차이만큼 이른 시각(최대 HOIST_SPREAD_MAX_MS) — 이재 그림(transfer.ts)의 로그 간격 판정이 몰려 온 간격이 아니라
 * 실제 발생 간격을 보게 한다. 워커는 표시 지연을 거친 화면 시각에 꺼낸 것만 보내므로 묶음은 보통 한 tick(33 ms) 분량이다
 */
export function hoistArrivals(items: readonly HoistItem[], now: number): number[] {
  let last = -Infinity
  for (const it of items) if (it[3] > last) last = it[3]
  return items.map((it) => (Number.isFinite(it[3]) && Number.isFinite(last) ? now - Math.min(HOIST_SPREAD_MAX_MS, Math.max(0, last - it[3])) : now))
}

export interface LiveWorkerHandle {
  /** 마지막으로 받은 차량 자리(없으면 빈 배열). 같은 객체를 다시 쓰므로 붙잡아 두지 말 것 */
  positions(): VehiclePosition[]
  /** 마지막 프레임을 받은 시각(performance.now) */
  readonly lastAt: number
  stop(): void
}

export function startLiveWorker(map: RailMap, onFrame?: () => void, onHoist?: (items: HoistItem[]) => void): LiveWorkerHandle {
  const worker = new Worker(new URL('./liveWorker.ts', import.meta.url), { type: 'module' })
  let ids: string[] = []
  let pool: VehiclePosition[] = []
  let out: VehiclePosition[] = []
  let lastAt = 0
  worker.onmessage = (e: MessageEvent<WorkerOut>) => {
    const m = e.data
    if (m.type === 'error') {
      console.warn('[3D 견학] 실시간 위치 워커 오류', m.message)
      return
    }
    if (m.type === 'hoist') {
      onHoist?.(m.items)
      return
    }
    if (m.type !== 'frame') return
    if (m.ids) {
      ids = m.ids
      // 차량 목록이 바뀌면 객체를 새로(ID 가 자리마다 고정되게)
      pool = ids.map((vehicleId) => ({ vehicleId, kind: 'estimated', place: { node: 0 }, at: 0, observedAt: 0, state: 'unknown' }) as VehiclePosition)
    }
    const b = m.buf
    const n = Math.min(ids.length, b.length / STRIDE)
    for (let i = 0; i < n; i++) {
      const o = i * STRIDE
      const p = pool[i]
      const place: MapPlace = b[o] === 1 ? { link: b[o + 1], offset: b[o + 2] } : { node: b[o + 1] }
      p.place = place
      p.headingLink = b[o + 3] >= 0 ? b[o + 3] : undefined
      p.state = STATES[b[o + 4]] ?? 'unknown'
      p.control = undefined
    }
    out = n === pool.length ? pool : pool.slice(0, n)
    lastAt = m.at
    onFrame?.()
  }
  const start: WorkerIn = { type: 'start', map }
  worker.postMessage(start)
  return {
    positions: () => out,
    get lastAt() {
      return lastAt
    },
    stop() {
      const stop: WorkerIn = { type: 'stop' }
      worker.postMessage(stop)
      worker.terminate()
    },
  }
}
