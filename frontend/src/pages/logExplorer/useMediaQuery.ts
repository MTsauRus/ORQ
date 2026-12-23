import { useSyncExternalStore } from 'react'

// DSH-526: 화면 폭에 따라 표 ↔ 카드, 상세 검색 펼침 ↔ 드로어를 고른다(CSS 구간과 같은 값을 쓴다).

export function useMediaQuery(query: string): boolean {
  return useSyncExternalStore(
    (notify) => {
      const m = window.matchMedia(query)
      m.addEventListener('change', notify)
      return () => m.removeEventListener('change', notify)
    },
    () => window.matchMedia(query).matches,
    () => false,
  )
}

/** 카드 목록 · 드로어로 바꾸는 폭(styles/log-explorer.css의 760px과 같음) */
export const MOBILE_QUERY = '(max-width: 760px)'
