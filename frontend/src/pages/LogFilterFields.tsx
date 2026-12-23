import { GROUPS, LEVELS, LOGGERS, activeCount, toggle, type LogFilters, EMPTY_FILTERS } from './logFilters'
import '../styles/log-filters.css'

// DSH-503 조회 조건의 분류 칸: 로그 종류 9종 · 레벨 · 그룹 10종 · 오류만. 서버에서 거른다(받은 행 안 거르기와 다름).
// 아무것도 고르지 않으면 그 종류는 전체다. 같은 종류 안은 "또는", 종류끼리는 "그리고".

function Chips<T extends string>({
  label, values, selected, onToggle, title,
}: {
  label: string
  values: readonly { value: T; text: string; title?: string }[]
  selected: readonly T[]
  onToggle: (v: T) => void
  title?: string
}) {
  return (
    <div className="lf-group" role="group" aria-label={label} title={title}>
      <span className="lf-label">
        {label}
        {selected.length === 0 && <em>전체</em>}
      </span>
      <div className="lf-chips">
        {values.map((v) => {
          const on = selected.includes(v.value)
          return (
            <button
              key={v.value}
              type="button"
              className={`lf-chip${on ? ' on' : ''}`}
              aria-pressed={on}
              title={v.title}
              onClick={() => onToggle(v.value)}
            >
              {v.text}
            </button>
          )
        })}
      </div>
    </div>
  )
}

export default function LogFilterFields({ value, onChange }: { value: LogFilters; onChange: (next: LogFilters) => void }) {
  const count = activeCount(value)
  return (
    <fieldset className="lf-fields">
      <legend>
        분류 조건
        {count > 0 && (
          <button type="button" className="text-button" onClick={() => onChange(EMPTY_FILTERS)}>
            분류 조건 지우기({count})
          </button>
        )}
      </legend>
      <Chips
        label="로그 종류"
        title="장비 로그 파일 종류(9종)"
        values={LOGGERS.map((l) => ({ value: l, text: l }))}
        selected={value.loggers}
        onToggle={(l) => onChange({ ...value, loggers: toggle(value.loggers, l, LOGGERS) })}
      />
      <Chips
        label="레벨"
        values={LEVELS.map((l) => ({ value: l, text: l }))}
        selected={value.levels}
        onToggle={(l) => onChange({ ...value, levels: toggle(value.levels, l, LEVELS) })}
      />
      <Chips
        label="그룹"
        values={GROUPS.map((g) => ({ value: g.code, text: `${g.code} ${g.label}`, title: g.label }))}
        selected={value.groups}
        onToggle={(g) => onChange({ ...value, groups: toggle(value.groups, g, GROUPS.map((x) => x.code)) })}
      />
      <label className="lf-check" title="레벨 ERROR · FATAL 이거나 결과가 실패(result=fail)인 줄">
        <input type="checkbox" checked={value.onlyErrors} onChange={(e) => onChange({ ...value, onlyErrors: e.target.checked })} />
        오류만(ERROR · FATAL · 실패 결과)
      </label>
    </fieldset>
  )
}
