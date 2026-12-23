import { useState, type ReactNode } from 'react'
import brandLogo from '../assets/brand/orq-logo.svg'
import brandMark from '../assets/brand/orque-mark.svg'
import type { ApiContact } from '../pages/useLogSearch'
import { Icon, type IconName } from '../ui'
import StatusStrip from './StatusStrip'
import type { ControlState } from '../devices/controlState'

// DSH-513 공통 골격(레이아웃 시안): 왼쪽 사이드바(워드마크 · 메뉴 · 개발 도구 · 시스템 상태 · 접기) · 위쪽 막대(현황 — DSH-524 에서 개발 서버 표시 · 알림 자리 뺌) · 본문 · 푸터.
// 화면 전환은 App이 가진 상태로 한다(주소 라우팅 없음).

export interface NavItem<T extends string> {
  id: T
  title: string
  icon: IconName
  /** 메뉴 오른쪽 작은 표시(데이터가 아직 없는 화면의 '준비 중', 개발용 'DEV') */
  tag?: string
}

const COLLAPSE_KEY = 'lc.sidebar.collapsed'

function loadCollapsed(): boolean {
  try {
    return localStorage.getItem(COLLAPSE_KEY) === '1'
  } catch {
    return false
  }
}

function saveCollapsed(v: boolean) {
  try {
    localStorage.setItem(COLLAPSE_KEY, v ? '1' : '0')
  } catch {
    // 저장소를 못 쓰면 이번 화면에서만 유지한다.
  }
}

const timeFormat = new Intl.DateTimeFormat('ko-KR', { hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false })

export default function AppShell<T extends string>({
  nav,
  devNav,
  active,
  home,
  onOpen,
  onPickStatus,
  contact,
  sidebar = true,
  bare = false,
  children,
}: {
  /** false 면 왼쪽 사이드바(로고 · 메뉴 · 조회 API 상태)를 그리지 않고 본문이 왼쪽 끝부터 */
  sidebar?: boolean
  /** true 면 위쪽 막대(현황)도 없이 본문이 창 전체(실시간 관제 — 현황은 화면 안 토글로) */
  bare?: boolean
  nav: NavItem<T>[]
  devNav: NavItem<T>[]
  /** 지금 화면 */
  active: T
  /** 워드마크를 누르면 여는 첫 화면 */
  home: NavItem<T>
  onOpen: (id: T) => void
  /** 상단 바 칸을 누름(관제 상태 · '' = 전체 차량) */
  onPickStatus?: (state: ControlState | '') => void
  /** 마지막 조회 API 응답(실제 응답만) */
  contact: ApiContact | null
  children: ReactNode
}) {
  const [collapsed, setCollapsed] = useState(loadCollapsed)

  function toggle() {
    setCollapsed((c) => {
      saveCollapsed(!c)
      return !c
    })
  }

  const item = (n: NavItem<T>) => {
    const on = active === n.id
    return (
      <button
        key={n.id}
        type="button"
        className={`nav-item ${on ? 'active' : ''}`}
        aria-current={on ? 'page' : undefined}
        title={collapsed ? n.title : undefined}
        onClick={() => onOpen(n.id)}
      >
        <Icon name={n.icon} size={17} />
        <span>{n.title}</span>
        {n.tag && <span className="nav-tag">{n.tag}</span>}
      </button>
    )
  }

  return (
    <div className={`app ${collapsed ? 'collapsed' : ''} ${sidebar ? '' : 'no-sidebar'} ${bare ? 'bare' : ''}`}>
      {sidebar && (
        <aside className="sidebar">
          <button type="button" className="brand" onClick={() => onOpen(home.id)} title={`첫 화면(${home.title})으로 이동`}>
            {/* DSH-515 로고: 펼치면 가로 로고, 접거나 좁은 화면이면 범고래만(CSS가 둘을 겹쳐 흐리게 바꾼다).
                가로 로고는 숨겨도 남아 있어 버튼 이름("ORQ")을 맡고, 범고래는 꾸밈이라 읽지 않는다 */}
            <img className="brand-name" src={brandLogo} alt="ORQ" />
            <img className="brand-mark" src={brandMark} alt="" aria-hidden="true" />
          </button>
          <nav aria-label="화면">{nav.map(item)}</nav>
          {devNav.length > 0 && (
            <>
              <div className="nav-caption">개발 도구</div>
              <nav aria-label="개발 도구">{devNav.map(item)}</nav>
            </>
          )}
          <div className="sidebar-bottom">
            <div className="system-status" title={contact ? `마지막 조회 ${timeFormat.format(contact.at)}` : '조회 응답을 받으면 표시됩니다'}>
              <span className={`dot ${contact === null ? 'gray' : contact.ok ? 'green' : 'red'}`} />
              <span className="system-status-text">
                {contact === null ? '조회 API 확인 전' : contact.ok ? '조회 API 응답 정상' : '조회 API 응답 없음'}
                <small>{contact ? `마지막 조회 ${timeFormat.format(contact.at)}` : '조회 응답을 받으면 표시됩니다'}</small>
              </span>
            </div>
            <button
              type="button"
              className="collapse-button"
              onClick={toggle}
              aria-label={collapsed ? '메뉴 펼치기' : '메뉴 접기'}
              aria-expanded={!collapsed}
            >
              <Icon name="collapse" size={16} />
            </button>
          </div>
        </aside>
      )}

      <div className="main-shell">
        {!bare && (
          <header className="topbar">
            <StatusStrip onPick={onPickStatus} />
          </header>
        )}
        {/* 푸터는 뺐다(사용자 요청 2026-11-17) */}
        <main>{children}</main>
      </div>
    </div>
  )
}
