// DSH-513 입력 상자(레이아웃 시안): 흰 상자 + placeholder. 이름은 화면에 보이지 않게(sr-only) 붙인다.

export function TextField({
  label,
  value,
  onChange,
  placeholder,
  width,
  disabled,
  onEnter,
}: {
  label: string
  value: string
  onChange: (v: string) => void
  placeholder?: string
  width?: number
  disabled?: boolean
  /** Enter로 다른 동작을 할 때(예: 그 기기의 로그 조회 열기) */
  onEnter?: () => void
}) {
  return (
    <label className="field" style={width ? { width } : undefined}>
      <span className="sr-only">{label}</span>
      <input
        value={value}
        placeholder={placeholder ?? label}
        maxLength={64}
        disabled={disabled}
        onChange={(e) => onChange(e.target.value)}
        onKeyDown={
          onEnter
            ? (e) => {
                if (e.key === 'Enter') {
                  e.preventDefault()
                  onEnter()
                }
              }
            : undefined
        }
      />
    </label>
  )
}

/** 고르는 상자. 첫 옵션(value '')이 시안의 placeholder 역할이다. */
export function SelectField({
  label,
  value,
  onChange,
  options,
  width,
  disabled,
  title,
}: {
  label: string
  value: string
  onChange: (v: string) => void
  options: { value: string; label: string }[]
  width?: number
  disabled?: boolean
  title?: string
}) {
  return (
    <label className="field" style={width ? { width } : undefined} title={title}>
      <span className="sr-only">{label}</span>
      <select value={value} disabled={disabled} onChange={(e) => onChange(e.target.value)}>
        {options.map((o) => (
          <option key={o.value} value={o.value}>
            {o.label}
          </option>
        ))}
      </select>
    </label>
  )
}

