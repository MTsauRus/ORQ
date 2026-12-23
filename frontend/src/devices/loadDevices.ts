import { fetchDevices } from '../api'
import { reportApiContact } from '../apiContact'

// DSH-505 장비 상태 API(GET /api/v1/devices) 주기 조회. DSH-524: 전체 관제 화면이 한 번 불러 기기 상태 표와 지도 상태 필터에 같이 쓴다.

/** 장비 상태 API 조회 간격 */
export const DEVICE_REFRESH_MS = 5_000

/** 응답 · 실패를 사이드바 '조회 API' 상태에도 알린다(DSH-524). 취소(다음 주기 · 화면 떠남)는 알리지 않는다 */
export const loadDevices = (signal: AbortSignal) =>
  fetchDevices(signal).then(
    (r) => {
      reportApiContact({ ok: true })
      return r
    },
    (error: unknown) => {
      if (!signal.aborted) reportApiContact({ error })
      throw error
    },
  )
