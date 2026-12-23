import { levelTone } from '../logLevel'

/** DSH-524 로그 레벨 배지 — 색과 글자를 같이(색만으로 구분하지 않게). 결과 표 · 기기 상세 최근 로그의 맨 앞 칸 */
export default function LevelBadge({ level }: { level: string | null | undefined }) {
  return <span className={`level-badge ${levelTone(level)}`}>{level || '—'}</span>
}
