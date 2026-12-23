import { lazy, Suspense, useEffect } from 'react'
import AppShell, { type NavItem } from './layout/AppShell'
import ErrorsPage from './pages/ErrorsPage'
import LogExplorerPage from './pages/logExplorer/LogExplorerPage'
import TrendPage from './pages/TrendPage'
import { errorFilters } from './pages/logFilters'
import { useLogSearch } from './pages/useLogSearch'
import { useLogExplorer } from './pages/logExplorer/useLogExplorer'
import './App.css'
import './styles/shell.css'
import './styles/components.css'

// DSH-531(사용자 요청 2026-11-17): 대시보드는 '실시간 관제'(3D) 한 화면뿐이다. 예전 독립 화면(전체 관제 · 로그 조회 · 로그 추이 ·
// 오류 모아보기)과 그 주소(#/overview · #/logs · #/trend · #/errors)는 없앴다 — 어떤 주소로 열어도 루트(/)의 실시간 관제.
// 로그 조회 · 오류 모아보기 · 통계는 실시간 관제 안 모달로만 연다(검색 상태는 여기 App 이 가져 모달을 닫았다 열어도 남는다).

const HOME: NavItem<'tour'> = { id: 'tour', title: '실시간 관제', icon: 'box' }

// 실시간 관제(3D) 화면: 열 때만 three.js 와 함께 불러온다
const TourPage = lazy(() => import('./pages/TourPage'))

function App() {
  // DSH-526: 로그 조회(장비별/시간순 · 상세 검색) 상태
  const q = useLogExplorer()
  // DSH-522 오류 모아보기 검색 상태
  const errorsQ = useLogSearch({ filters: errorFilters(false), noise: 'include', summary: false })

  // 예전 화면 주소(#/...)로 들어오면 # 를 지워 루트 그대로
  useEffect(() => {
    if (window.location.hash) window.history.replaceState(null, '', window.location.pathname + window.location.search)
    document.title = `${HOME.title} · ORQ`
  }, [])

  return (
    <AppShell sidebar={false} bare nav={[HOME]} devNav={[]} active="tour" home={HOME} onOpen={() => undefined} contact={null}>
      <Suspense fallback={<div className="tour-message">실시간 관제 화면을 불러오는 중…</div>}>
        <TourPage
          modals={{
            search: ({ openDevice }) => <LogExplorerPage x={q} onOpenDevice={openDevice} />,
            errors: () => <ErrorsPage q={errorsQ} />,
            stats: ({ openSearch }) => (
              <TrendPage
                onOpenLogs={(deviceId, from, to) => {
                  q.searchRange(deviceId, from, to)
                  openSearch()
                }}
              />
            ),
          }}
        />
      </Suspense>
    </AppShell>
  )
}

export default App
