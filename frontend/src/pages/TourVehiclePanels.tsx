import { useEffect, useRef, useState } from 'react'
import { OHT_PARTS, type OhtPartId } from '../map/oht3d/ohtParts'
import type { DeviceParts } from '../devices/useDeviceParts'
import { REASON_LABEL, type TourAlert } from '../map/tour/alerts'
import { VehiclePartDetail, VehiclePartsList } from './VehiclePartsStatus'
import VehicleRecentLogs from './VehicleRecentLogs'
import { Icon } from '../ui'

// DSH-531 실시간 관제 3D 위에 뜨는 불투명 패널들. 기기 상세의 부품 목록 · 최근 로그 화면을 그대로 쓴다.
//   - 위 가운데: 떠 있는 알림 한 줄(누르면 목록)
//   - 왼쪽: 고른 OHT 부품 상태. 부품을 누르면 오른쪽에 그 부품 상세가 뜨고 로그가 그 부품 관련 로그 종류로 좁혀진다(ohtPartLogs)
//   - 오른쪽: 부품 상세(전체 관제 기기 상세와 같은 카드) + 최근 로그(범위: 기기 전체 / 고른 부품)
//   - 좌하단 · 우하단 ‹ ›: 이상 기기 목록(번호 순)에서 이전 · 다음 기기

/** 고른 OHT 부품 상태(왼쪽) */
export function TourPartsPanel({
  deviceId,
  abnormal,
  part,
  onPart,
  onClose,
  deviceParts,
}: {
  deviceId: string
  abnormal: boolean
  part: OhtPartId | null
  onPart: (p: OhtPartId | null) => void
  onClose: () => void
  /** 부품 상태(오른쪽 부품 상세와 같은 값 — 화면이 한 번만 받아 나눠 준다) */
  deviceParts: DeviceParts
}) {
  const { parts, otherNote } = deviceParts
  return (
    <section className="tour-panel" aria-label={`${deviceId} 부품 상태`}>
      <header className="tour-panel-head">
        <strong>{deviceId}</strong>
        {abnormal && <span className="tour-badge abnormal">이상</span>}
        <span className="tour-panel-actions">
          <button type="button" className="tour-text-btn" onClick={onClose} title="닫고 이 기기 아래로(Esc)">
            닫기
          </button>
        </span>
      </header>
      <VehiclePartsList parts={parts} selectedId={part} onSelect={onPart} />
      {otherNote && <p className="tour-panel-note">{otherNote}</p>}
    </section>
  )
}

/** 오른쪽: 고른 부품 상세(전체 관제 기기 상세와 같은 카드) + 최근 로그(제목에 범위 — 기기 전체 / 고른 부품) */
export function TourLogsPanel({
  deviceId,
  part,
  onPart,
  deviceParts,
  linked,
  mock,
}: {
  deviceId: string
  part: OhtPartId | null
  onPart: (p: OhtPartId | null) => void
  deviceParts: DeviceParts
  linked: boolean
  mock: boolean
}) {
  return (
    <section className="tour-panel tour-panel-right" aria-label={`${deviceId} 부품 상세 · 로그`}>
      {/* 부품을 골랐을 때만 그 부품 상세 — 고르지 않았으면 최근 로그만(안내 문구 없음) */}
      {part && (
        <div className="tour-part-detail">
          <VehiclePartDetail parts={deviceParts.parts} selectedId={part} onSelect={onPart} />
        </div>
      )}
      <h3 className="tour-logs-head">
        최근 로그 <small className="vd-h3-note">{part ? OHT_PARTS.find((p) => p.id === part)?.name : '기기 전체'}</small>
      </h3>
      <VehicleRecentLogs key={deviceId} deviceId={deviceId} partId={part} linked={linked} mock={mock} />
    </section>
  )
}

/** 좌하단 · 우하단 ‹ ›(이상 기기 이전 · 다음). 평소 연하게, 이상 기기가 없으면 끈다 */
/** 이전 · 다음 이상 기기 화살표(굵은 선 — 글자 ‹ › 는 3D 위에서 가늘어 잘 안 보였다) */
function StepChevron({ dir }: { dir: 'prev' | 'next' }) {
  return (
    <svg viewBox="0 0 24 24" width="20" height="20" aria-hidden="true" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round">
      <path d={dir === 'prev' ? 'M15 5l-7 7 7 7' : 'M9 5l7 7-7 7'} />
    </svg>
  )
}

export function TourStepButtons({ count, onStep }: { count: number; onStep: (step: 1 | -1) => void }) {
  const title = count ? `이상 기기 ${count}대` : '이상 기기가 없습니다'
  return (
    <>
      <button type="button" className="tour-step tour-step-prev" disabled={!count} onClick={() => onStep(-1)} title={title} aria-label="이전 이상 기기">
        <StepChevron dir="prev" />
      </button>
      <button type="button" className="tour-step tour-step-next" disabled={!count} onClick={() => onStep(1)} title={title} aria-label="다음 이상 기기">
        <StepChevron dir="next" />
      </button>
    </>
  )
}

/** 알림 한 줄의 제목 · 설명 */
function alertTitle(a: TourAlert): string {
  if (a.summary) return `지금 이상 ${a.summary}대`
  return a.kind === 'error' ? `${a.deviceId} 오류 로그 ${a.count ?? 1}건` : `${a.deviceId} 이상 발생!`
}
function alertSub(a: TourAlert): string {
  // 제목을 되풀이하는 말은 쓰지 않는다 — 이상 사유(있을 때)와 시각만
  const what = a.summary ? `${a.deviceId}부터` : a.kind === 'error' ? '' : (a.reason && (REASON_LABEL[a.reason] ?? a.reason)) || ''
  const at = new Date(a.at).toLocaleTimeString(undefined, { hour12: false })
  return what ? `${what}, ${at}` : at
}

/**
 * 위 가운데 떠 있는 알림 하나(가장 최근 알림 + 전체 수). 누르면 아래에 알림 목록이 떠서(float) 거기서 기기를 고른다 — 리뷰(2026-11-13):
 * 알림은 하나로, 누르면 떠 있게. 목록에서 누르면 그 기기를 고른 것과 같고, ✕ 는 그 알림만 지운다. 바깥을 누르거나 Esc 면 목록이 닫힌다
 */
export function TourAlerts({ list, onOpen, onDismiss }: { list: readonly TourAlert[]; onOpen: (id: string) => void; onDismiss: (key: string) => void }) {
  const [open, setOpen] = useState(false)
  const box = useRef<HTMLDivElement>(null)
  useEffect(() => {
    if (!open) return
    const onDown = (e: PointerEvent) => {
      if (box.current && !box.current.contains(e.target as Node)) setOpen(false)
    }
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Escape') {
        e.stopPropagation()
        setOpen(false)
      }
    }
    window.addEventListener('pointerdown', onDown)
    window.addEventListener('keydown', onKey, true)
    return () => {
      window.removeEventListener('pointerdown', onDown)
      window.removeEventListener('keydown', onKey, true)
    }
  }, [open])
  if (!list.length) return null
  const latest = list[0]
  return (
    <div className="tour-alerts" ref={box} aria-live="polite">
      <button type="button" className={`tour-alert tour-alert-pill ${latest.kind}`} aria-expanded={open} onClick={() => setOpen((v) => !v)} title="알림 목록 열기">
        <span className="tour-alert-dot" aria-hidden="true" />
        <span className="tour-alert-text">
          <strong>{alertTitle(latest)}</strong>
          <small>{alertSub(latest)}</small>
        </span>
        <span className="tour-alert-count" aria-label={`알림 ${list.length}건`}>
          {list.length}
        </span>
      </button>
      {open && (
        <ul className="tour-alert-pop" aria-label="이상 · 오류 알림">
          {list.map((a) => (
            <li key={a.key} className={`tour-alert-item ${a.kind}`}>
              <button
                type="button"
                className="tour-alert-body"
                onClick={() => {
                  setOpen(false)
                  onOpen(a.deviceId)
                }}
              >
                <span className="tour-alert-dot" aria-hidden="true" />
                <span className="tour-alert-text">
                  <strong>{alertTitle(a)}</strong>
                  <small>{alertSub(a)}</small>
                </span>
              </button>
              <button type="button" className="tour-alert-close" onClick={() => onDismiss(a.key)} aria-label="알림 지우기" title="알림 지우기">
                <Icon name="close" size={14} />
              </button>
            </li>
          ))}
        </ul>
      )}
    </div>
  )
}

/** 오른쪽 위 도움말(조작) — ? 버튼으로 켜고 끈다 */
export function TourHelp({ open }: { open: boolean }) {
  if (!open) return null
  return (
    <div className="tour-help-pop" role="dialog" aria-label="조작 도움말">
      <strong>조작</strong>
      <dl>
        <dt>WASD · 방향키</dt>
        <dd>이동</dd>
        <dt>Shift</dt>
        <dd>달리기</dd>
        <dt>Space</dt>
        <dd>점프, 두 번 누르면 날기</dd>
        <dt>날 때 Space · C</dt>
        <dd>위로, 아래로</dd>
        <dt>마우스 끌기 · V</dt>
        <dd>둘러보기, 마우스 잠금</dd>
        <dt>O</dt>
        <dd>2D 지도</dd>
        <dt>OHT 누르기</dt>
        <dd>따라 타기</dd>
        <dt>따라 탈 때 1 · 2 · 3 · 4</dt>
        <dd>시점(기본, 측면, 앞면, 부감)</dd>
        <dt>Esc · 닫기</dt>
        <dd>내리기</dd>
        <dt>R</dt>
        <dd>처음 자리</dd>
      </dl>
    </div>
  )
}
