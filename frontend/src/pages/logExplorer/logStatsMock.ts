// DSH-526 개발용 집계 Mock(지어낸 값). 개발 서버에서 VITE_LOG_STATS=mock일 때만 동적으로 불러온다(useLogExplorer) —
// 운영 빌드에서는 import.meta.env.DEV가 false라 이 파일이 번들에 들어가지 않는다. 화면은 stats.mock으로 '개발용 Mock'을 붙인다.

import type { LogSearchRequestDto } from '../../types/log-contract.ts'
import type { Track } from './logQuery.ts'
import { autoBucketMs, type LogStats, type StatsBucket, type StatsDevice } from './logStats.ts'

/** 개발용 Mock(지어낸 값). 같은 조건이면 같은 값. 화면은 stats.mock으로 경고를 붙인다 */
/** known: 장비 목록 API(/api/v1/devices)에서 받은 ID. 장비 조건이 없을 때 이 장비들로 나눈다(없으면 MOCK-*) */
export function mockStats(search: LogSearchRequestDto, track: Track, known: readonly string[] = []): LogStats {
  let seed = [...JSON.stringify(search)].reduce((h, c) => (h * 31 + c.charCodeAt(0)) >>> 0, 7)
  const rnd = () => ((seed = (seed * 1103515245 + 12345) >>> 0) % 1000) / 1000
  const from = Date.parse(search.from)
  const to = Date.parse(search.to)
  const bms = autoBucketMs(to - from)
  const first = Math.floor(from / bms) * bms
  const buckets: StatsBucket[] = []
  for (let s = first; s < to; s += bms) {
    const total = Math.round(200 + rnd() * 800)
    buckets.push({ start: new Date(Math.max(s, from)).toISOString(), end: new Date(Math.min(s + bms, to)).toISOString(), total, ...(track === 'failed' ? {} : { errors: Math.round(total * rnd() * 0.05) }) })
  }
  const total = buckets.reduce((s, b) => s + b.total, 0)
  const errors = buckets.reduce((s, b) => s + (b.errors ?? 0), 0)
  const ids = search.device_ids?.length ? search.device_ids
    : known.length ? [...known] : Array.from({ length: 12 }, (_, i) => `MOCK-${String(i + 1).padStart(3, '0')}`)
  // 장비별로 나눠 합계가 정확히 맞게
  const share = ids.map(() => rnd() + 0.1)
  const sShare = share.reduce((a, b) => a + b, 0)
  const devices: StatsDevice[] = ids.map((id, i) => ({ deviceId: id, total: Math.floor((total * share[i]) / sShare), ...(track === 'failed' ? {} : { errors: Math.floor((errors * share[i]) / sShare), lastErrorAt: null }) }))
  devices[0].total += total - devices.reduce((s, d) => s + d.total, 0)
  if (track !== 'failed') devices[0].errors = (devices[0].errors ?? 0) + errors - devices.reduce((s, d) => s + (d.errors ?? 0), 0)
  // 오류가 있는 장비만 기간 안의 최근 오류 시각(지어낸 값)
  if (track !== 'failed') for (const d of devices) d.lastErrorAt = d.errors ? new Date(to - Math.floor(rnd() * (to - from))).toISOString() : null
  devices.sort((a, b) => (b.errors ?? 0) - (a.errors ?? 0) || b.total - a.total || a.deviceId.localeCompare(b.deviceId))
  return {
    track, from: search.from, to: search.to, computedAt: new Date().toISOString(), bucketMs: bms, total, ...(track === 'failed' ? {} : { errors }),
    devices, buckets,
    ...(track === 'failed' ? { reasons: [{ reason: 'INVALID_FIELD', total: Math.round(total * 0.6) }, { reason: 'INVALID_TIME', total: total - Math.round(total * 0.6) }] } : {}),
    mock: true,
  }
}
