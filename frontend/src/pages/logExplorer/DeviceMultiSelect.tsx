import { useId, useRef, useState, type KeyboardEvent } from 'react'
import { matchDevices, resolveDeviceId } from '../../devices/deviceIdInput.ts'
import type { DeviceIdsState } from '../../devices/useDeviceIds.ts'
import { Icon } from '../../ui.tsx'
import { DEVICE_ID_PATTERN, MAX_DEVICES } from './logQuery.ts'

// DSH-526 장비 여러 대 고르기(최대 100대). 장비 목록은 GET /api/v1/devices(최근 수신 장비)이고, 목록에 없는 장비도 직접 입력으로 더한다.
// 번호만 쳐도 장비 ID로 바꾼다(5 → OHT-0005, DSH-520 규칙). Enter · 쉼표로 더하고, 칩의 ×로 뺀다.

const SHOW = 50

export default function DeviceMultiSelect({ value, onChange, devices, onLoad }: {
  value: string[]
  onChange: (next: string[]) => void
  devices: DeviceIdsState
  onLoad: () => void
}) {
  const [text, setText] = useState('')
  const [open, setOpen] = useState(false)
  const [hint, setHint] = useState('')
  const listId = useId()
  const inputRef = useRef<HTMLInputElement>(null)
  const known = devices.kind === 'done' ? devices.ids : []
  const match = matchDevices(known.filter((id) => !value.includes(id)), text, SHOW)

  function add(raw: string) {
    const ids = raw.split(/[,\s]+/).map((s) => resolveDeviceId(s, known)).filter(Boolean)
    if (!ids.length) return
    const next = [...value]
    for (const id of ids) {
      if (!DEVICE_ID_PATTERN.test(id)) { setHint(`'${id}'는 장비 ID 형식이 아니에요`); return }
      if (next.includes(id)) continue
      if (next.length >= MAX_DEVICES) { setHint(`최대 ${MAX_DEVICES}대까지 고를 수 있어요`); break }
      next.push(id)
    }
    onChange(next)
    setText('')
    setHint('')
  }

  function onKey(e: KeyboardEvent<HTMLInputElement>) {
    if ((e.key === 'Enter' || e.key === ',') && text.trim()) {
      e.preventDefault()
      add(text)
    } else if (e.key === 'Backspace' && !text && value.length) {
      onChange(value.slice(0, -1))
    } else if (e.key === 'Escape') {
      setOpen(false)
    } else if (e.key === 'ArrowDown') {
      setOpen(true)
      onLoad()
    }
  }

  // 고를 장비가 없고 입력도 없으면 목록(빈 안내)을 띄우지 않는다 — 모두 고른 뒤에도 '더 고를 장비가 없어요'가 남지 않게
  const nothingToPick = devices.kind === 'done' && match.ids.length === 0 && !text.trim()
  const listOpen = open && !nothingToPick

  return (
    <div className="lx-devices" onBlur={(e) => { if (!e.currentTarget.contains(e.relatedTarget as Node | null)) setOpen(false) }}>
      <div className="lx-devices-box" onClick={() => inputRef.current?.focus()}>
        {value.map((id) => (
          <span key={id} className="lx-tag">
            {id}
            <button type="button" aria-label={`${id} 빼기`} onClick={(e) => { e.stopPropagation(); onChange(value.filter((x) => x !== id)) }}><Icon name="close" size={12} /></button>
          </span>
        ))}
        <input
          ref={inputRef}
          value={text}
          role="combobox"
          aria-expanded={listOpen}
          aria-controls={listId}
          aria-label="장비 추가"
          placeholder={value.length ? '' : '전체 장비 · 번호나 ID 입력'}
          onChange={(e) => { setText(e.target.value); setOpen(true); onLoad() }}
          onFocus={() => { setOpen(true); onLoad() }}
          onKeyDown={onKey}
        />
      </div>
      {value.length > 0 && <button type="button" className="text-button lx-clear-devices" onClick={() => onChange([])}>모두 빼기</button>}
      {listOpen && (
        <ul className="lx-devices-list" id={listId} role="listbox">
          {devices.kind === 'loading' && <li className="lx-devices-note">장비 목록을 불러오는 중…</li>}
          {devices.kind === 'error' && <li className="lx-devices-note">장비 목록을 불러오지 못했어요. 직접 입력하고 Enter를 누르세요.</li>}
          {devices.kind === 'done' && match.ids.length === 0 && (
            <li className="lx-devices-note">{`목록에 없음 · Enter로 '${resolveDeviceId(text, known)}' 추가`}</li>
          )}
          {match.ids.map((id) => (
            <li key={id} role="option" aria-selected={false}>
              <button type="button" onMouseDown={(e) => e.preventDefault()} onClick={() => add(id)}>{id}</button>
            </li>
          ))}
          {match.total > match.ids.length && <li className="lx-devices-note">{match.total}대 중 {match.ids.length}대 표시 · 더 입력해 좁히세요</li>}
        </ul>
      )}
      {(value.length > 0 || hint) && (
        <span className="lx-devices-count">
          {value.length > 0 && `${value.length}대 선택`}
          {hint && <em>{value.length > 0 ? ' · ' : ''}{hint}</em>}
        </span>
      )}
    </div>
  )
}
