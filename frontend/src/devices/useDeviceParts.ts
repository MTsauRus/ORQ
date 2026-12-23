import { useEffect, useMemo, useState } from 'react'
import { fetchDeviceParts } from '../api'
import type { PartStatus } from '../map/position/vehicleSummary'
import { PART_REFRESH_MS, otherAlarmsNote, partsFromResponse, unknownParts, type DevicePartsResponse } from './partStatus'

// DSH-527 기기 상세가 열려 있는 동안 그 기기의 부품 상태를 주기적으로 읽는다. 다른 기기로 바꾸면 이전 기기 응답을 쓰지 않는다.
// 실패하면 옛 응답을 그대로 두지 않고 확인 불가로(지난 판정이 지금 상태처럼 보이지 않게).

type Loaded = { id: string; res: DevicePartsResponse } | { id: string; error: string }

export interface DeviceParts {
  parts: PartStatus[]
  /** 부품에 잇지 못한 열린 알람 안내(없으면 null) */
  otherNote: string | null
}

export function useDeviceParts(deviceId: string | null): DeviceParts {
  const [loaded, setLoaded] = useState<Loaded | null>(null)

  useEffect(() => {
    if (deviceId === null) return
    let ac = new AbortController()
    let timer = 0
    const load = () => {
      ac = new AbortController()
      const signal = ac.signal
      fetchDeviceParts(deviceId, signal)
        .then((res) => setLoaded({ id: deviceId, res }))
        .catch((e: unknown) => {
          if (!signal.aborted) setLoaded({ id: deviceId, error: e instanceof Error ? e.message : String(e) })
        })
        .finally(() => {
          if (!signal.aborted) timer = window.setTimeout(load, PART_REFRESH_MS)
        })
    }
    load()
    return () => {
      ac.abort()
      window.clearTimeout(timer)
    }
  }, [deviceId])

  return useMemo(() => {
    const mine = loaded && loaded.id === deviceId ? loaded : null
    if (!mine) return { parts: unknownParts('부품 상태를 불러오는 중'), otherNote: null }
    if ('error' in mine) return { parts: unknownParts(`부품 상태를 불러오지 못함 — ${mine.error}`), otherNote: null }
    return { parts: partsFromResponse(mine.res), otherNote: otherAlarmsNote(mine.res) }
  }, [loaded, deviceId])
}
