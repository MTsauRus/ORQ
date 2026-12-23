import { useEffect, useMemo, useState, type FormEvent } from 'react'
import type { NoiseFilter } from '../../api.ts'
import { eventTypes } from '../../eventLabels.ts'
import type { LogGroup, LogLevel, LoggerName, LogType } from '../../types/log-row.ts'
import { Icon } from '../../ui.tsx'
import { GROUPS, LEVELS, LOGGERS, toggle } from '../logFilters.ts'
import DeviceMultiSelect from './DeviceMultiSelect.tsx'
import {
  MAX_DATA, RANGE_PRESETS, advancedCount, draftChanged, presetIndex, type DataRow, type IdMatchKind, type SearchDraft,
} from './logQuery.ts'
import { MOBILE_QUERY, useMediaQuery } from './useMediaQuery.ts'
import type { LogExplorer } from './useLogExplorer.ts'

// DSH-526 FE-1 검색 영역. 기본 조건(기간 · 장비 · 레벨 · 메시지) + 상세 검색(지금 API가 받는 필터만).
// 편집 중 값은 검색을 눌러야 적용된다(바뀐 게 있으면 '적용 안 된 변경' 표시). 적재 실패 조회는 상세 검색에서만 고른다.

const NOISE: { value: NoiseFilter; label: string; title: string }[] = [
  { value: 'exclude', label: '숨김', title: '주기 스냅샷 · 반복 대기 로그 제외(기본)' },
  { value: 'include', label: '포함', title: '모든 로그' },
  { value: 'only', label: '만 보기', title: '반복 · 주기 로그만' },
]
const DATA_OPS = ['=', '!=', '>', '>=', '<', '<='] as const
const ALL_TYPES = eventTypes()
/** 좁은 화면에서는 이름을 숨기는 칸(고른 칸은 늘 보임) — 10개가 들어갈 자리가 없을 때 */
const MINOR_TICKS: ReadonlySet<string> = new Set(['15m', '30m', '3h', '12h', '3d'])

export default function SearchPanel({ x }: { x: LogExplorer }) {
  const d = x.draft
  const mobile = useMediaQuery(MOBILE_QUERY)
  const [advOpen, setAdvOpen] = useState(false)
  const changed = draftChanged(d, x.applied)
  const adv = advancedCount(d)
  const busy = x.list.kind === 'loading'

  function submit(e?: FormEvent) {
    e?.preventDefault()
    if (x.apply() && mobile) setAdvOpen(false)
  }

  // 드로어가 열린 동안 Esc로 닫기
  useEffect(() => {
    if (!(mobile && advOpen)) return
    const onKey = (e: KeyboardEvent) => e.key === 'Escape' && setAdvOpen(false)
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [mobile, advOpen])

  return (
    <section className="panel query-panel lx-search" aria-label="로그 검색 조건">
      <form className="panel-body lx-search-form" onSubmit={submit}>
        <div className="lx-basic">
          <fieldset className="lx-field lx-range">
            <legend className="lx-range-legend">
              조회 기간
              <button type="button" className={`text-button lx-range-custom${d.preset === 'custom' ? ' on' : ''}`} aria-pressed={d.preset === 'custom'}
                onClick={() => x.update(toggleCustom(d))}>직접 설정</button>
            </legend>
            <RangeSlider d={d} update={x.update} />
            {d.preset === 'custom' && (
              <div className="lx-custom">
                <label>시작<input type="datetime-local" step={1} value={d.customFrom} onChange={(e) => x.update({ customFrom: e.target.value })} required /></label>
                <label>끝(미포함)<input type="datetime-local" step={1} value={d.customTo} onChange={(e) => x.update({ customTo: e.target.value })} required /></label>
              </div>
            )}
          </fieldset>
          <div className="lx-field lx-device-field">
            <span className="lx-label">장비</span>
            <DeviceMultiSelect value={d.devices} onChange={(devices) => x.update({ devices })} devices={x.devices} onLoad={x.loadDevices} />
          </div>
          <fieldset className="lx-field">
            <legend>로그 레벨</legend>
            <div className="lf-chips">
              {LEVELS.map((l) => (
                <button key={l} type="button" aria-pressed={d.levels.includes(l)} className={`lf-chip${d.levels.includes(l) ? ' on' : ''}`}
                  onClick={() => x.update({ levels: toggle<LogLevel>(d.levels, l, LEVELS) })}>{l}</button>
              ))}
            </div>
          </fieldset>
          <label className="lx-field lx-text">
            <span className="lx-label">메시지 검색어</span>
            <input value={d.text} maxLength={256} onChange={(e) => x.update({ text: e.target.value })}
              placeholder="로그 내용 문구(대소문자 구분)" title="data 안 문자열 값에서 이 문구를 포함하는 줄을 찾습니다. 숫자 · 키 이름은 대상이 아니에요" />
          </label>
        </div>

        <div className="lx-actions">
          <button type="button" className={`button lx-adv-toggle${advOpen ? ' on' : ''}`} aria-expanded={advOpen} aria-controls="lx-advanced"
            onClick={() => setAdvOpen((v) => !v)}>
            상세 검색{adv > 0 && <span className="lx-count">{adv}</span>}
          </button>
          {changed && <span className="lx-dirty" role="status">적용 안 된 변경이 있어요</span>}
          <button type="button" className="button" onClick={x.resetDraft}>초기화</button>
          <button type="submit" className="button primary" disabled={busy}>{busy ? '검색 중…' : '검색'}</button>
        </div>

        {x.invalid.length > 0 && (
          <ul className="lx-invalid" role="alert">{x.invalid.map((m) => <li key={m}>{m}</li>)}</ul>
        )}

        {advOpen && mobile && <div className="lx-drawer-backdrop" onClick={() => setAdvOpen(false)} />}
        {advOpen && (
          <div id="lx-advanced" className={mobile ? 'lx-advanced lx-drawer' : 'lx-advanced'} role={mobile ? 'dialog' : undefined}
            aria-modal={mobile || undefined} aria-label="상세 검색">
            {mobile && (
              <div className="lx-drawer-head">
                <strong>상세 검색</strong>
                <button type="button" className="icon-button" aria-label="상세 검색 닫기" onClick={() => setAdvOpen(false)}><Icon name="close" size={16} /></button>
              </div>
            )}
            <AdvancedFields d={d} update={x.update} />
            {mobile && (
              <div className="lx-drawer-foot">
                <button type="button" className="button" onClick={() => setAdvOpen(false)}>닫기</button>
                <button type="submit" className="button primary" disabled={busy}>검색</button>
              </div>
            )}
          </div>
        )}
      </form>
    </section>
  )
}

/**
 * 조회 기간 슬라이더(최근 5분 ~ 7일, 10칸). 칸 이름은 슬라이더 위, 고른 칸은 진하게.
 * 직접 설정은 제목 옆 버튼 — 직접 설정 중에 손잡이를 옮기면 그 칸으로 돌아간다
 */
function RangeSlider({ d, update }: { d: SearchDraft; update: (p: Partial<SearchDraft>) => void }) {
  const custom = d.preset === 'custom'
  const i = presetIndex(d)
  const current = RANGE_PRESETS[i]
  const last = RANGE_PRESETS.length - 1
  // 손잡이 중심과 같은 비율 위치. 양 끝 글자는 칸 밖으로 나가지 않게 위치만큼 왼쪽으로 당긴다(0% → 왼쪽 맞춤, 100% → 오른쪽 맞춤)
  const at = (k: number) => ({ left: `${(k / last) * 100}%`, transform: `translateX(-${(k / last) * 100}%)` })
  return (
    <div className={`lx-range-slider${custom ? ' custom' : ''}`}>
      <div className="lx-range-ticks" aria-hidden="true">
        {RANGE_PRESETS.map((p, k) => (
          <span key={p.value} className={[!custom && k === i ? 'on' : '', MINOR_TICKS.has(p.value) ? 'minor' : '', k === 0 || k === last ? 'edge' : ''].filter(Boolean).join(' ') || undefined} style={at(k)}>{p.short}</span>
        ))}
      </div>
      <input
        type="range"
        min={0}
        max={last}
        step={1}
        value={i}
        aria-label="조회 기간"
        aria-valuetext={custom ? '직접 설정' : current.label}
        onChange={(e) => update({ preset: RANGE_PRESETS[Number(e.target.value)].value })}
      />
    </div>
  )
}

/** 직접 설정 켜기 · 끄기(끄면 손잡이가 있던 칸으로) */
function toggleCustom(d: SearchDraft): Partial<SearchDraft> {
  if (d.preset === 'custom') return { preset: RANGE_PRESETS[presetIndex(d)].value }
  return { preset: 'custom', ...(d.customFrom ? {} : defaultCustom()) }
}

function defaultCustom(): Pick<SearchDraft, 'customFrom' | 'customTo'> {
  const two = (n: number) => String(n).padStart(2, '0')
  const f = (t: Date) => `${t.getFullYear()}-${two(t.getMonth() + 1)}-${two(t.getDate())}T${two(t.getHours())}:${two(t.getMinutes())}:00`
  const to = new Date(Math.ceil(Date.now() / 60_000) * 60_000)
  return { customFrom: f(new Date(to.getTime() - 3_600_000)), customTo: f(to) }
}

function AdvancedFields({ d, update }: { d: SearchDraft; update: (p: Partial<SearchDraft>) => void }) {
  return (
    <div className="lx-adv-grid">
      <fieldset className="lx-field lx-track">
        <legend>조회 대상</legend>
        <div className="lx-seg" role="radiogroup" aria-label="조회 대상">
          <button type="button" role="radio" aria-checked={d.track === 'stored'} className={d.track === 'stored' ? 'on' : ''} onClick={() => update({ track: 'stored' })}>정상 적재 로그</button>
          <button type="button" role="radio" aria-checked={d.track === 'failed'} className={d.track === 'failed' ? 'on' : ''} onClick={() => update({ track: 'failed' })}>적재 실패 로그</button>
        </div>
      </fieldset>

      <fieldset className="lx-field">
        <legend>이벤트 그룹</legend>
        <div className="lf-chips">
          {GROUPS.map((g) => (
            <button key={g.code} type="button" aria-pressed={d.groups.includes(g.code)} className={`lf-chip${d.groups.includes(g.code) ? ' on' : ''}`}
              onClick={() => update({ groups: toggle<LogGroup>(d.groups, g.code, GROUPS.map((x) => x.code)) })}>{g.label} <span className="lx-code">{g.code}</span></button>
          ))}
        </div>
      </fieldset>

      <TypePicker value={d.types} onChange={(types) => update({ types })} />

      <fieldset className="lx-field">
        <legend>Logger</legend>
        <div className="lf-chips">
          {LOGGERS.map((l) => (
            <button key={l} type="button" aria-pressed={d.loggers.includes(l)} className={`lf-chip${d.loggers.includes(l) ? ' on' : ''}`}
              onClick={() => update({ loggers: toggle<LoggerName>(d.loggers, l, LOGGERS) })}>{l}</button>
          ))}
        </div>
      </fieldset>

      <IdField label="Carrier ID" value={d.carrier} onChange={(carrier) => update({ carrier })} />
      <IdField label="Port ID" value={d.port} onChange={(port) => update({ port })} />
      <label className="lx-field lx-small"><span className="lx-label">Alarm Code</span>
        <input inputMode="numeric" value={d.alarmCode} onChange={(e) => update({ alarmCode: e.target.value })} placeholder="정수" /></label>
      <label className="lx-field lx-small"><span className="lx-label">Node</span>
        <input inputMode="numeric" value={d.node} onChange={(e) => update({ node: e.target.value })} placeholder="정수" /></label>
      <label className="lx-field"><span className="lx-label">Method</span>
        <input value={d.method} maxLength={256} onChange={(e) => update({ method: e.target.value })} placeholder="정확히 일치" /></label>
      <label className="lx-field"><span className="lx-label">오류 문구</span>
        <input value={d.message} maxLength={256} onChange={(e) => update({ message: e.target.value })} placeholder="err · reason 포함" /></label>

      <DataFields rows={d.data} onChange={(data) => update({ data })} />

      <fieldset className="lx-field">
        <legend>반복 · 주기 로그</legend>
        <div className="lx-seg" role="radiogroup" aria-label="반복 · 주기 로그">
          {NOISE.map((n) => (
            <button key={n.value} type="button" role="radio" aria-checked={d.noise === n.value} title={n.title}
              className={d.noise === n.value ? 'on' : ''} onClick={() => update({ noise: n.value })}>{n.label}</button>
          ))}
        </div>
      </fieldset>
      <label className="lx-check">
        <input type="checkbox" checked={d.onlyErrors} onChange={(e) => update({ onlyErrors: e.target.checked })} />
        오류 로그만
      </label>
    </div>
  )
}

function IdField({ label, value, onChange }: { label: string; value: { value: string; match: IdMatchKind }; onChange: (v: { value: string; match: IdMatchKind }) => void }) {
  return (
    <div className="lx-field lx-id">
      <span className="lx-label">{label}</span>
      <div className="lx-inline">
        <input value={value.value} maxLength={256} aria-label={label} onChange={(e) => onChange({ ...value, value: e.target.value })} />
        <select aria-label={`${label} 일치 방식`} value={value.match} onChange={(e) => onChange({ ...value, match: e.target.value as IdMatchKind })}>
          <option value="exact">정확히</option>
          <option value="prefix">앞부분</option>
        </select>
      </div>
    </div>
  )
}

function TypePicker({ value, onChange }: { value: LogType[]; onChange: (v: LogType[]) => void }) {
  const [q, setQ] = useState('')
  const list = useMemo(() => {
    const t = q.trim().toLowerCase()
    return t ? ALL_TYPES.filter((x) => x.code.toLowerCase().includes(t) || x.label.toLowerCase().includes(t)) : ALL_TYPES
  }, [q])
  const pick = (code: string) => onChange((value.includes(code as LogType) ? value.filter((v) => v !== code) : [...value, code as LogType]))
  return (
    <fieldset className="lx-field lx-types">
      <legend>이벤트 유형 {value.length > 0 && <em>{value.length}개</em>}</legend>
      <input value={q} onChange={(e) => setQ(e.target.value)} placeholder="코드 · 이름" aria-label="이벤트 유형 찾기" />
      <div className="lx-type-list" role="group" aria-label="이벤트 유형">
        {list.map((t) => (
          <label key={t.code} className={value.includes(t.code as LogType) ? 'on' : ''}>
            <input type="checkbox" checked={value.includes(t.code as LogType)} onChange={() => pick(t.code)} />
            <span className="lx-code">{t.code}</span> {t.label}
          </label>
        ))}
        {list.length === 0 && <span className="lx-note">결과 없음</span>}
      </div>
      {value.length > 0 && <button type="button" className="text-button" onClick={() => onChange([])}>선택 해제</button>}
    </fieldset>
  )
}

function DataFields({ rows, onChange }: { rows: DataRow[]; onChange: (v: DataRow[]) => void }) {
  const set = (i: number, p: Partial<DataRow>) => onChange(rows.map((r, j) => {
    if (j !== i) return r
    const n = { ...r, ...p }
    // 문자 · 참거짓은 = · != 만(서버 규칙)
    if (n.kind !== 'number' && n.op !== '=' && n.op !== '!=') n.op = '='
    if (p.kind === 'boolean') n.value = 'true'
    return n
  }))
  return (
    <fieldset className="lx-field lx-data">
      <legend>data 조건</legend>
      {rows.map((r, i) => (
        <div key={i} className="lx-data-row">
          <input aria-label="data 경로" placeholder="경로(예: speed)" value={r.path} onChange={(e) => set(i, { path: e.target.value })} />
          <select aria-label="비교" value={r.op} onChange={(e) => set(i, { op: e.target.value as DataRow['op'] })}>
            {DATA_OPS.filter((op) => r.kind === 'number' || op === '=' || op === '!=').map((op) => <option key={op} value={op}>{op}</option>)}
          </select>
          <select aria-label="값 종류" value={r.kind} onChange={(e) => set(i, { kind: e.target.value as DataRow['kind'] })}>
            <option value="number">숫자</option><option value="string">문자</option><option value="boolean">참거짓</option>
          </select>
          {r.kind === 'boolean'
            ? <select aria-label="값" value={r.value} onChange={(e) => set(i, { value: e.target.value })}><option value="true">참</option><option value="false">거짓</option></select>
            : <input aria-label="값" placeholder="값" value={r.value} inputMode={r.kind === 'number' ? 'decimal' : undefined} onChange={(e) => set(i, { value: e.target.value })} />}
          <button type="button" className="icon-button" aria-label="이 조건 빼기" onClick={() => onChange(rows.filter((_, j) => j !== i))}><Icon name="close" size={14} /></button>
        </div>
      ))}
      {rows.length < MAX_DATA && (
        <button type="button" className="text-button" onClick={() => onChange([...rows, { path: '', op: '=', kind: 'number', value: '' }])}>+ data 조건 추가</button>
      )}
    </fieldset>
  )
}
