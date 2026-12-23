// 맵 객체를 일정 크기 격자에 나눠 담아, 화면에 보이는 것만 그리고(컬링) 클릭한 곳 근처만 찾는다(DSH-514).
// 포트가 수만 개라 매번 전부 훑지 않게 한다. 런타임 import 없음(Node 검사 스크립트).
import type { MapBounds } from './model.ts'

export class SpatialGrid {
  private readonly cell: number
  private readonly buckets = new Map<string, number[]>()
  private readonly seen: Uint32Array
  private stamp = 0

  /** @param cell 격자 한 칸(mm) @param count 넣을 객체 수(0..count-1 번호로 넣는다) */
  constructor(cell: number, count: number) {
    this.cell = cell
    this.seen = new Uint32Array(count)
  }

  /** i번 객체를 경계 상자에 걸치는 모든 칸에 넣는다. */
  insert(i: number, minX: number, minY: number, maxX: number, maxY: number) {
    const c = this.cell
    for (let gx = Math.floor(minX / c); gx <= Math.floor(maxX / c); gx++) {
      for (let gy = Math.floor(minY / c); gy <= Math.floor(maxY / c); gy++) {
        const k = `${gx},${gy}`
        const b = this.buckets.get(k)
        if (b) b.push(i)
        else this.buckets.set(k, [i])
      }
    }
  }

  /** 범위에 걸칠 수 있는 객체 번호(중복 없음, 순서 없음). 정확한 겹침 판정은 호출한 쪽이 한다. */
  query(b: MapBounds, out: number[] = []): number[] {
    out.length = 0
    const c = this.cell
    this.stamp = (this.stamp + 1) >>> 0
    if (this.stamp === 0) {
      this.seen.fill(0)
      this.stamp = 1
    }
    const x0 = Math.floor(b.minX / c)
    const x1 = Math.floor(b.maxX / c)
    const y0 = Math.floor(b.minY / c)
    const y1 = Math.floor(b.maxY / c)
    // 화면이 맵보다 훨씬 넓으면 칸을 하나씩 도는 대신 모든 칸을 돈다
    if ((x1 - x0 + 1) * (y1 - y0 + 1) > this.buckets.size) {
      for (const [k, items] of this.buckets) {
        const [gx, gy] = k.split(',').map(Number)
        if (gx >= x0 && gx <= x1 && gy >= y0 && gy <= y1) this.collect(items, out)
      }
      return out
    }
    for (let gx = x0; gx <= x1; gx++) {
      for (let gy = y0; gy <= y1; gy++) {
        const items = this.buckets.get(`${gx},${gy}`)
        if (items) this.collect(items, out)
      }
    }
    return out
  }

  private collect(items: number[], out: number[]) {
    for (const i of items) {
      if (this.seen[i] !== this.stamp) {
        this.seen[i] = this.stamp
        out.push(i)
      }
    }
  }
}

/** 점(px, py)에서 선분(ax, ay)-(bx, by)까지 거리. */
export function distanceToSegment(px: number, py: number, ax: number, ay: number, bx: number, by: number): number {
  const dx = bx - ax
  const dy = by - ay
  const len2 = dx * dx + dy * dy
  const t = len2 === 0 ? 0 : Math.max(0, Math.min(1, ((px - ax) * dx + (py - ay) * dy) / len2))
  return Math.hypot(px - (ax + t * dx), py - (ay + t * dy))
}
