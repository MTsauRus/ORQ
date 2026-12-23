import { useEffect, useState } from 'react'

// DSH-505 주기 조회: 화면이 보일 때만 intervalMs마다 다시 부른다(숨으면 쉬고, 다시 보이면 바로 한 번). 응답이 늦으면 앞 요청을 취소한다.
// 실패해도 마지막으로 받은 값은 남긴다 — 표가 한 번의 오류로 비지 않게(오류는 따로 알린다).

export interface Polled<T> {
  data: T | null
  error: string | null
  /** 첫 응답을 기다리는 중 */
  loading: boolean
}

export function usePolling<T>(load: (signal: AbortSignal) => Promise<T>, intervalMs: number): Polled<T> {
  const [state, setState] = useState<Polled<T>>({ data: null, error: null, loading: true })
  useEffect(() => {
    let ac: AbortController | null = null
    let timer = 0
    async function run() {
      ac?.abort()
      const mine = new AbortController()
      ac = mine
      try {
        const data = await load(mine.signal)
        if (!mine.signal.aborted) setState({ data, error: null, loading: false })
      } catch (e) {
        if (!mine.signal.aborted) setState((s) => ({ data: s.data, error: e instanceof Error ? e.message : String(e), loading: false }))
      }
    }
    function schedule() {
      window.clearTimeout(timer)
      if (document.visibilityState === 'visible') timer = window.setTimeout(tick, intervalMs)
    }
    function tick() {
      void run().finally(schedule)
    }
    function onVisible() {
      if (document.visibilityState === 'visible') tick()
      else window.clearTimeout(timer)
    }
    tick()
    document.addEventListener('visibilitychange', onVisible)
    return () => {
      document.removeEventListener('visibilitychange', onVisible)
      window.clearTimeout(timer)
      ac?.abort()
    }
  }, [load, intervalMs])
  return state
}
