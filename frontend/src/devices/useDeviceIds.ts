import { useEffect, useRef, useState } from 'react'
import { fetchDevices } from '../api'
import { sortDeviceIds } from './deviceIdInput'

// DSH-520 로그 조회 장비 드롭다운 · 번호 변환에 쓰는 장비 ID 목록. GET /api/v1/devices(DSH-505)를 처음 필요할 때 한 번 받는다.
// 이 API는 지금 수신 중이거나 최근(저장 5분 · 오류 창) 줄이 있는 장비만 준다. 과거에만 로그가 있는 장비는 목록에 없고 직접 입력으로 찾는다.

export type DeviceIdsState = { kind: 'idle' } | { kind: 'loading' } | { kind: 'error' } | { kind: 'done'; ids: string[] }

export function useDeviceIds() {
  const [state, setState] = useState<DeviceIdsState>({ kind: 'idle' })
  const inflight = useRef<AbortController | null>(null)
  const loaded = useRef(false)
  useEffect(() => () => inflight.current?.abort(), [])

  /** 아직 없거나 실패했으면 받는다. 받는 중이거나 이미 받았으면 그대로 둔다. */
  function load() {
    if (loaded.current || inflight.current) return
    const ctrl = new AbortController()
    inflight.current = ctrl
    setState({ kind: 'loading' })
    fetchDevices(ctrl.signal)
      .then((r) => {
        loaded.current = true
        setState({ kind: 'done', ids: sortDeviceIds(r.devices.map((d) => d.deviceId)) })
      })
      .catch(() => {
        if (!ctrl.signal.aborted) setState({ kind: 'error' })
      })
      .finally(() => {
        if (inflight.current === ctrl) inflight.current = null
      })
  }

  return { state, load }
}
