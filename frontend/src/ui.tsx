// DSH-513 공용 아이콘 · 배지. 아이콘 경로는 디자인 시안과 같고 play · terminal · collapse(사이드바 접기)만 더했다.
// 외부 아이콘 글꼴 · CDN 없이 인라인 SVG로 그린다(사내망).

export type IconName =
  | 'grid'
  | 'box'
  | 'logs'
  | 'search'
  | 'alert'
  | 'bell'
  | 'chevron'
  | 'refresh'
  | 'expand'
  | 'play'
  | 'terminal'
  | 'collapse'
  | 'map'
  | 'trend'
  | 'close'
  | 'down'

const PATHS: Record<IconName, string> = {
  grid: 'M3 3h7v7H3z M14 3h7v7h-7z M3 14h7v7H3z M14 14h7v7h-7z',
  box: 'm12 3 9 5v9l-9 5-9-5V8z M3 8l9 5 9-5 M12 13v9',
  logs: 'M6 3h12v18H6z M9 7h6 M9 11h6 M9 15h4',
  search: 'M20 20l-5-5 M17 10a7 7 0 1 1-14 0 7 7 0 0 1 14 0',
  alert: 'm12 3 10 18H2z M12 9v5 M12 17v.5',
  bell: 'M5 17h14l-2-3V9a5 5 0 0 0-10 0v5z M10 21h4',
  chevron: 'm9 5 7 7-7 7',
  refresh: 'M20 8a8 8 0 1 0 0 8 M20 3v5h-5',
  expand: 'M8 3H3v5 M16 3h5v5 M3 16v5h5 M21 16v5h-5',
  play: 'M7 4l13 8-13 8z',
  terminal: 'M3 5h18v14H3z M7 10l3 2-3 2 M13 14h4',
  collapse: 'm15 5-7 7 7 7',
  map: 'M3 6l6-3 6 3 6-3v15l-6 3-6-3-6 3z M9 3v15 M15 6v15',
  trend: 'M3 3v18h18 M7 15l4-4 3 3 6-6 M15 8h5v5',
  // 실시간 관제(DSH-531): 지우기 · 빼기 · 목록 펼침
  close: 'M6 6l12 12 M18 6 6 18',
  down: 'm6 9 6 6 6-6',
}

export function Icon({ name, size = 18 }: { name: IconName; size?: number }) {
  return (
    <svg
      width={size}
      height={size}
      viewBox="0 0 24 24"
      fill="none"
      stroke="currentColor"
      strokeWidth="1.6"
      strokeLinecap="round"
      strokeLinejoin="round"
      aria-hidden="true"
    >
      <path d={PATHS[name]} />
    </svg>
  )
}

/** 글자에 맞는 색 배지. 클래스는 `b-<소문자, 공백은 ->`(App.css). */
export function Badge({ text, title }: { text: string; title?: string }) {
  return (
    <span className={`badge b-${text.toLowerCase().replace(/\s+/g, '-')}`} title={title}>
      {text}
    </span>
  )
}
