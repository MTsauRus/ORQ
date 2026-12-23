// DSH-514 실시간 스트림 시험 도구(지어낸 맵 · 지어낸 차량 — 실제 맵 · 로그 없음).
// 가짜 서버 · 가짜 전송은 src/map/position/liveMock.ts(개발 서버의 가짜 실시간 출처와 같은 코드)에 있고,
// 여기에는 Node 시험만 쓰는 지어낸 고리 맵 · 가짜 시계(FakeClock, 결과가 매번 같다)를 둔다.
import type { LiveClock } from '../src/map/position/liveFeed.ts'
import { MOCK_T0 } from '../src/map/position/liveMock.ts'
import { indexRailMap, type RailMapIndex } from '../src/map/railMapIndex.ts'
import { parseRailMap } from '../src/map/validate.ts'

export { MockLiveServer, MockTransport, TICK_MS, rng } from '../src/map/position/liveMock.ts'

/** 지어낸 맵: 노드 n개가 1 m 간격 고리(i → i+1), 10번째 노드마다 지름길 분기(i → i+5, 4 m) */
export function ringMap(n: number): RailMapIndex {
  const nodes = Array.from({ length: n }, (_, i) => ({ id: i + 1, name: `n${i + 1}`, x: i * 1000, y: 0, zcu: null, zcuRole: 'none' as const }))
  const links: { id: number; name: string; from: number; to: number; bay: string; length: number; curve: boolean }[] = []
  for (let i = 0; i < n; i++) links.push({ id: links.length + 1, name: `l${links.length + 1}`, from: i + 1, to: ((i + 1) % n) + 1, bay: 'B', length: 1000, curve: false })
  for (let i = 0; i + 5 < n; i += 10) links.push({ id: links.length + 1, name: `l${links.length + 1}`, from: i + 1, to: i + 6, bay: 'B', length: 4000, curve: false })
  return indexRailMap(
    parseRailMap({
      schemaVersion: 1,
      unit: 'mm',
      source: { format: 'mock', converter: 'mock@1', fileName: 'mock.xlsx', fileBytes: 1, modifiedAt: '2030-01-01T00:00:00Z', sha256: '0', loadedAt: '2030-01-01T00:00:00Z' },
      bounds: { minX: 0, minY: 0, maxX: n * 1000, maxY: 0 },
      idRules: { node: 'mock', link: 'mock' },
      nodes,
      links,
      bays: [{ id: 'B', kind: 'intrabay', neighbors: [], bounds: { minX: 0, minY: 0, maxX: n * 1000, maxY: 0 } }],
      equipment: [],
      ports: [],
      zcus: [],
      vehicleTypes: [],
      assumptions: [],
      warnings: [],
    }),
  )
}

/** 가짜 시계: advance(ms)로 시간을 흘리면 그 사이 타이머를 시각순으로 부른다 */
export class FakeClock implements LiveClock {
  private t: number
  private seq = 0
  private timers = new Map<number, { at: number; fn: () => void }>()
  constructor(start = MOCK_T0) {
    this.t = start
  }
  now(): number {
    return this.t
  }
  setTimeout(fn: () => void, ms: number): unknown {
    const id = ++this.seq
    this.timers.set(id, { at: this.t + ms, fn })
    return id
  }
  clearTimeout(h: unknown): void {
    this.timers.delete(h as number)
  }
  advance(ms: number): void {
    const end = this.t + ms
    for (;;) {
      let next: [number, { at: number; fn: () => void }] | undefined
      for (const e of this.timers) if (e[1].at <= end && (!next || e[1].at < next[1].at || (e[1].at === next[1].at && e[0] < next[0]))) next = e
      if (!next) break
      this.timers.delete(next[0])
      this.t = next[1].at
      next[1].fn()
    }
    this.t = end
  }
}

/** 마이크로태스크(Snapshot 응답)를 흘려보낸다 */
export const flush = () => new Promise<void>((r) => setImmediate(r))
