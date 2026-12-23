import { useEffect, useMemo, useRef, useState } from 'react'
import { ROW_H, blockAt, rowsOf } from '../map/tour/listWindow'
import { searchIds } from '../map/tour/vehicleSearch'
import { Icon } from '../ui'

// DSH-531 3D 견학 기기 목록 드롭다운(오른쪽 위 '기기 ▾'). 열면 위에 번호 거르기 칸(앞부분 — 숫자만 치면 번호 부분으로도), 아래에 기기 목록
// (관제 색 점 · 번호 순). 누르거나 Enter 면 그 기기 시점으로 간다. ↑ ↓ 로 고르고 Esc · 바깥 누르면 닫힌다. 한 번에 SHOW 개까지 보인다.
// 목록은 보이는 줄(+ 앞뒤 여유 줄)만 그린다 — 전부 그리면 3D 위에서 휠로 굴릴 때 프레임이
// 크게 떨어진다.
// 그릴 범위는 8줄 묶음으로 옮긴다(listWindow.ts) — 굴린 자리를 그대로 상태로 두면 스크롤 이벤트마다 다시 그렸다(2026-11-16)

const SHOW = 300

export interface VehicleEntry {
  id: string
  color: string | null
}

export default function TourVehicleSearch({ list, onPick, onOpenChange }: { list: () => VehicleEntry[]; onPick: (id: string) => void; onOpenChange?: (open: boolean) => void }) {
  const [open, setOpen] = useState(false)
  // 열려 있는 동안 3D 그리기를 줄인다(TourPage → engine.setFrameCap) — 목록 스크롤과 3D 가 내장 GPU 를 나눠 써 둘 다 끊겼다
  useEffect(() => onOpenChange?.(open), [open, onOpenChange])
  const [q, setQ] = useState('')
  const [active, setActive] = useState(0)
  const [all, setAll] = useState<VehicleEntry[]>([])
  /** 굴린 자리의 묶음 번호(listWindow.blockAt) — 묶음이 바뀔 때만 다시 그린다 */
  const [block, setBlock] = useState(0)
  const box = useRef<HTMLDivElement>(null)
  const input = useRef<HTMLInputElement>(null)
  const listEl = useRef<HTMLUListElement>(null)
  // 목록 · 거르기 결과는 목록이나 검색어가 바뀔 때만 다시 만든다(↑ ↓ 로 고른 행이 바뀔 때마다 3,000대를 다시 훑지 않게)
  const colorOf = useMemo(() => new Map(all.map((e) => [e.id, e.color])), [all])
  const { ids, total } = useMemo(() => {
    const term = q.trim()
    if (!term) return { ids: all.slice(0, SHOW).map((e) => e.id), total: all.length }
    const hit = searchIds(all.map((e) => e.id), q, Number.MAX_SAFE_INTEGER)
    return { ids: hit.slice(0, SHOW), total: hit.length }
  }, [all, q])

  useEffect(() => {
    if (!open) return
    input.current?.focus()
    const onDown = (e: PointerEvent) => {
      if (box.current && !box.current.contains(e.target as Node)) setOpen(false)
    }
    window.addEventListener('pointerdown', onDown)
    return () => window.removeEventListener('pointerdown', onDown)
  }, [open])

  const { first, last } = rowsOf(block, ids.length)
  /** 목록을 맨 위로(검색어 바뀜 · 다시 엶) */
  const toTop = () => {
    if (listEl.current) listEl.current.scrollTop = 0
    setBlock(0)
  }
  /** ↑ ↓ 로 고른 줄이 목록 칸 밖이면 보이게 굴린다 */
  const moveActive = (next: number) => {
    setActive(next)
    const el = listEl.current
    if (!el) return
    const y = next * ROW_H
    if (y < el.scrollTop) el.scrollTop = y
    else if (y + ROW_H > el.scrollTop + el.clientHeight) el.scrollTop = y + ROW_H - el.clientHeight
  }

  const pick = (id: string) => {
    onPick(id)
    setOpen(false)
    setQ('')
  }
  const toggle = () => {
    if (!open) {
      const byNumber = (a: VehicleEntry, b: VehicleEntry) => a.id.localeCompare(b.id, undefined, { numeric: true })
      setAll(list().sort(byNumber))
      setActive(0)
      setBlock(0)
    }
    setOpen((v) => !v)
  }

  return (
    <div className="tour-search" ref={box}>
      <button type="button" className={`tour-tool tour-tool-wide ${open ? 'open' : ''}`} aria-expanded={open} onClick={toggle} title="기기 목록">
        기기 <Icon name="down" size={14} />
      </button>
      {open && (
        <div className="tour-search-pop">
          <input
            ref={input}
            className="tour-search-input"
            value={q}
            placeholder="번호로 거르기 (예: 12, OHT-01)"
            aria-label="기기 번호 거르기"
            onChange={(e) => {
              setQ(e.target.value)
              setActive(0)
              toTop()
            }}
            onKeyDown={(e) => {
              if (e.key === 'ArrowDown') {
                e.preventDefault()
                moveActive(Math.max(0, Math.min(active + 1, ids.length - 1)))
              } else if (e.key === 'ArrowUp') {
                e.preventDefault()
                moveActive(Math.max(active - 1, 0))
              } else if (e.key === 'Enter' && ids[active]) {
                pick(ids[active])
              } else if (e.key === 'Escape') {
                e.stopPropagation()
                setOpen(false)
              }
            }}
          />
          <ul ref={listEl} className="tour-search-list" role="listbox" aria-label="기기 목록" onScroll={(e) => setBlock(blockAt(e.currentTarget.scrollTop))}>
            {ids.length === 0 && <li className="tour-search-empty">{all.length ? '맞는 기기가 없습니다' : '보이는 기기가 없습니다'}</li>}
            {first > 0 && <li className="tour-search-gap" style={{ height: first * ROW_H }} aria-hidden="true" />}
            {ids.slice(first, last).map((id, k) => {
              const i = first + k
              return (
                <li key={id}>
                  <button type="button" role="option" aria-selected={i === active} className={i === active ? 'active' : ''} onClick={() => pick(id)}>
                    <i style={{ background: colorOf.get(id) ?? '#8b94a1' }} aria-hidden="true" />
                    {id}
                  </button>
                </li>
              )
            })}
            {last < ids.length && <li className="tour-search-gap" style={{ height: (ids.length - last) * ROW_H }} aria-hidden="true" />}
          </ul>
          <p className="tour-search-count">{total > ids.length ? `${total.toLocaleString()}대 중 ${ids.length}대 표시` : `${total.toLocaleString()}대`}</p>
        </div>
      )}
    </div>
  )
}
