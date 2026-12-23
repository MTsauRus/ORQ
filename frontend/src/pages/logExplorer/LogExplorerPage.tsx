import ResultsView from './ResultsView.tsx'
import SearchPanel from './SearchPanel.tsx'
import type { LogExplorer } from './useLogExplorer.ts'
import '../../styles/log-explorer.css'

// DSH-526 로그 조회 화면(개편). 순서: 기본 검색 · 상세 검색 → 결과 목록(정렬) → 상세 창.
// 적용한 조건 칩 · 요약 지표 · 시간대별 분포는 뺐다 — 로그 추이는 따로 화면을 만든다(StatsView.tsx 는 그때 다시 쓴다).
// 기존 상세 창(LogDetailModal: 원문 JSON · 앞뒤 로그 · 지연 단계 · Carrier/Port/Node/Alarm)을 그대로 쓴다.

export default function LogExplorerPage({ x, onOpenDevice }: { x: LogExplorer; onOpenDevice?: (deviceId: string) => void }) {
  return (
    <div className="lx-page">
      <SearchPanel x={x} />
      <ResultsView x={x} onOpenDevice={onOpenDevice} />
    </div>
  )
}
