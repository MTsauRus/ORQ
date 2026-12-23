import { useEffect, useRef, type ReactNode } from 'react'

// DSH-531 실시간 관제 위 판 — 로그 검색 · 오류 · 통계는 오른쪽에 붙는 옆 판(왼쪽에 3D 가 그대로 보인다, 가리는 막 없음),
// 2D 지도(fit)는 가운데 큰 판. 닫기 단추 · Esc · 바깥(3D) 누르면 닫힌다. 열리면 판에 초점, 닫히면 연 버튼으로 되돌린다.

export default function TourModal({
  title,
  fit = false,
  onClose,
  children,
}: {
  title: string
  /** 가운데 큰 판에 내용을 맞춰 넣는다(스크롤 없음) — 2D 지도. 아니면 오른쪽 옆 판 */
  fit?: boolean
  onClose: () => void
  children: ReactNode
}) {
  const panel = useRef<HTMLDivElement>(null)
  useEffect(() => {
    const before = document.activeElement
    panel.current?.focus({ preventScroll: true })
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Escape') {
        e.stopPropagation()
        onClose()
      }
    }
    window.addEventListener('keydown', onKey, true)
    return () => {
      window.removeEventListener('keydown', onKey, true)
      if (before instanceof HTMLElement && before.isConnected) before.focus({ preventScroll: true })
    }
  }, [onClose])
  return (
    <div
      className={`tour-modal-backdrop ${fit ? 'fit' : ''}`}
      onPointerDown={(e) => {
        if (e.target === e.currentTarget) onClose()
      }}
    >
      <div ref={panel} className={`tour-modal ${fit ? 'fit' : ''}`} role="dialog" aria-modal="true" aria-label={title} tabIndex={-1}>
        <header className="tour-modal-head">
          <strong>{title}</strong>
          <button type="button" className="tour-text-btn" onClick={onClose} title="닫기(Esc)">
            닫기
          </button>
        </header>
        <div className={`tour-modal-body ${fit ? 'fit' : ''}`}>{children}</div>
      </div>
    </div>
  )
}
