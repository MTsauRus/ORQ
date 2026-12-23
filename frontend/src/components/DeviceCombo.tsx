import { useEffect, useId, useMemo, useRef, useState, type KeyboardEvent } from 'react'
import { matchDevices, resolveDeviceId } from '../devices/deviceIdInput'
import type { DeviceIdsState } from '../devices/useDeviceIds'
import { Icon } from '../ui'
import '../styles/device-combo.css'

// DSH-520 로그 조회 장비 입력. 직접 입력이 기본이고, 화살표(또는 ↓ 키)를 누를 때만 장비 목록을 펼쳐 고른다.
// 번호 → 장비 ID 변환은 조회할 때(useLogSearch) 한다. 여기서는 목록 거르기 · 고르기만 한다.

/** 5,000대를 다 그리지 않는다. 더 입력해 좁히게 한다 */
const MAX_SHOWN = 200
const NO_IDS: string[] = []

interface Props {
  value: string
  onChange: (value: string) => void
  devices: DeviceIdsState
  /** 목록을 처음 열 때 장비 목록을 받게 한다 */
  onLoad: () => void
}

export default function DeviceCombo({ value, onChange, devices, onLoad }: Props) {
  const listId = useId()
  const inputRef = useRef<HTMLInputElement>(null)
  const listRef = useRef<HTMLUListElement>(null)
  const [open, setOpen] = useState(false)
  /** 목록을 연 뒤 글자를 고쳤는지. 안 고쳤고 이미 고른 장비 그대로면 전체를 보여 준다 */
  const [typed, setTyped] = useState(false)
  /** 키보드로 가리키는 항목(0 = 전체 장비), -1은 없음 */
  const [active, setActive] = useState(-1)

  const ids = devices.kind === 'done' ? devices.ids : NO_IDS
  const query = !typed && ids.includes(value.trim()) ? '' : value
  const match = useMemo(() => matchDevices(ids, query, MAX_SHOWN), [ids, query])
  const options = ['', ...match.ids]

  useEffect(() => {
    if (!open) return
    const target = active >= 0 ? `[data-index="${active}"]` : '[aria-selected="true"]'
    listRef.current?.querySelector(target)?.scrollIntoView({ block: 'nearest' })
  }, [open, active])

  function openList() {
    onLoad()
    setTyped(false)
    setActive(-1)
    setOpen(true)
  }

  function close() {
    setOpen(false)
    setActive(-1)
  }

  function pick(id: string) {
    onChange(id)
    close()
    inputRef.current?.focus()
  }

  function onKeyDown(e: KeyboardEvent<HTMLInputElement>) {
    const key = e.key
    if (key === 'ArrowDown' || key === 'ArrowUp') {
      e.preventDefault()
      if (!open) return openList()
      const last = options.length - 1
      setActive((i) => (key === 'ArrowDown' ? (i >= last ? 0 : i + 1) : i <= 0 ? last : i - 1))
    } else if (key === 'Enter' && open && active >= 0) {
      // 고르기만 하고 조회는 하지 않는다. 목록이 닫혀 있으면 Enter는 그대로 조회
      e.preventDefault()
      pick(options[active])
    } else if (key === 'Enter' || key === 'Escape') {
      close()
    }
  }

  const selected = value.trim()
  const note =
    devices.kind === 'loading' || devices.kind === 'idle' ? '장비 목록을 불러오는 중…'
      : devices.kind === 'error' ? '장비 목록을 불러오지 못했습니다. 다시 열면 재시도합니다. 직접 입력은 그대로 됩니다.'
      : ids.length === 0 ? '지금 수신 중이거나 최근 저장된 장비가 없습니다. 번호나 장비 ID를 직접 입력하세요.'
      : match.total === 0 && query.trim() ? `맞는 장비가 없습니다. 조회하면 ${resolveDeviceId(query, ids)}로 찾습니다.`
      : match.total > match.ids.length ? `${match.total.toLocaleString()}대 중 ${match.ids.length}대 표시 — 더 입력해 좁히세요`
      : null

  return (
    <div
      className="device-combo"
      onBlur={(e) => {
        if (!e.currentTarget.contains(e.relatedTarget)) close()
      }}
    >
      <input
        ref={inputRef}
        role="combobox"
        aria-expanded={open}
        aria-controls={listId}
        aria-autocomplete="list"
        aria-activedescendant={open && active >= 0 ? `${listId}-${active}` : undefined}
        value={value}
        onChange={(e) => {
          onChange(e.target.value)
          setTyped(true)
          setActive(-1)
        }}
        onKeyDown={onKeyDown}
        placeholder="전체 장비"
        maxLength={64}
        autoComplete="off"
        spellCheck={false}
      />
      <button
        type="button"
        className="device-combo-toggle"
        tabIndex={-1}
        aria-label={open ? '장비 목록 닫기' : '장비 목록 열기'}
        aria-expanded={open}
        aria-controls={listId}
        onMouseDown={(e) => e.preventDefault()}
        onClick={() => {
          if (open) return close()
          openList()
          inputRef.current?.focus()
        }}
      >
        <Icon name="chevron" size={14} />
      </button>
      {open && (
        <div className="device-combo-pop">
          <ul id={listId} ref={listRef} role="listbox" aria-label="장비 목록">
            {options.map((id, i) => (
              <li
                key={id || '전체'}
                id={`${listId}-${i}`}
                data-index={i}
                role="option"
                aria-selected={id === selected}
                className={i === active ? 'active' : undefined}
                onMouseDown={(e) => e.preventDefault()}
                onClick={() => pick(id)}
              >
                {id || '전체 장비'}
              </li>
            ))}
          </ul>
          {note && <p className="device-combo-note">{note}</p>}
        </div>
      )}
    </div>
  )
}
