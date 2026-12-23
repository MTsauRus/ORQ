import { OHT_PART_LOG_TYPES } from '../map/oht3d/ohtPartLogs'
import { OHT_PART_TONE_STYLE, type OhtPartId, type OhtPartTone } from '../map/oht3d/ohtParts'
import { PROVISIONAL_PARTS, describePart, type PartStatus } from '../map/position/vehicleSummary'

// DSH-514 OHT 상세 — 부품 상태 목록 · 선택한 부품의 상세. DSH-527: 부품 상태는 부품 상태 API(알람 코드 → 부품)의 판정을 parts 로 받는다.
// ERROR 로그를 특정 부품의 이상으로 잇지 않고, 응답이 없으면 근거 없는 '정상' 대신 '확인 불가'로 둔다.
// 선택은 바깥(OverviewVehicleDetail)이 한 상태로 갖고 3D 모델과 같이 쓴다 — 이 목록은 보여 주고 누른 것을 알리기만 한다.
// 목록 · 선택 부품 상세를 따로 내보낸다 — 상세 관제 화면은 목록을 가운데 열, 상세를 오른쪽 열에 둔다(1열 화면은 차례대로).

/** 아이콘은 부품 역할만 나타내며, 상태는 별도 배지로 표시한다. */
const PART_VISUAL: Record<OhtPartId, { path: string; description: string }> = {
  drive: { path: 'M10 4h11v8H10z M7 10a6 6 0 1 0 0 12 6 6 0 0 0 0-12 M7 14a2 2 0 1 0 0 4 2 2 0 0 0 0-4', description: '레일 이동' },
  hoist: { path: 'M4 3h16v4H4z M9 7v10 M15 7v10 M6 17h12v4H6z', description: '상하 이송' },
  gripper: { path: 'M3 5h18v5H3z M7 10v10h4 M17 10v10h-4', description: '화물 고정' },
  sensor: { path: 'M4 5h16v12H4z M8 21h8 M12 17v4 M12 8a3 3 0 1 0 0 6 3 3 0 0 0 0-6', description: '주변 감지' },
  comm: { path: 'M4 12h16v9H4z M12 12V8 M8 5a6 6 0 0 1 8 0 M5 2a10 10 0 0 1 14 0 M8 17h.1 M12 17h4', description: '관제 통신' },
  control: { path: 'M6 3h12v18H6z M10 7h4v4h-4z M10 15h4 M10 18h4', description: '동작 제어' },
}

function VehiclePartIcon({ id }: { id: OhtPartId }) {
  return (
    <svg width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
      <path d={PART_VISUAL[id].path} />
    </svg>
  )
}

function PartBadge({ tone }: { tone: OhtPartTone }) {
  return <span className={`vd-part-state ${tone}`}>{OHT_PART_TONE_STYLE[tone].label}</span>
}

interface ListProps {
  parts?: readonly PartStatus[]
  /** 선택한 부품(없으면 null) */
  selectedId?: OhtPartId | null
  /** 부품을 누름(고른 부품을 다시 누르면 해제 — null) · 선택 해제(null). 없으면 읽기 전용 목록 */
  onSelect?(id: OhtPartId | null): void
}

/** 부품 목록(버튼 6개 — 고른 부품은 aria-pressed) */
export function VehiclePartsList({ parts = PROVISIONAL_PARTS, selectedId = null, onSelect }: ListProps) {
  return (
    <ul className="vd-parts-list">
      {parts.map((p) => {
        const body = (
          <>
            <span className="vd-part-mark" aria-hidden="true">
              <VehiclePartIcon id={p.id} />
            </span>
            <span className="vd-part-name"><strong>{p.name}</strong><small>{PART_VISUAL[p.id].description}</small></span>
            <PartBadge tone={p.tone} />
          </>
        )
        const on = p.id === selectedId
        return (
          <li key={p.id}>
            {onSelect ? (
              <button type="button" className={`vd-part ${p.tone} ${on ? 'selected' : ''}`} aria-pressed={on} onClick={() => onSelect(on ? null : p.id)}>
                {body}
              </button>
            ) : (
              <div className={`vd-part ${p.tone}`}>{body}</div>
            )}
          </li>
        )
      })}
    </ul>
  )
}

/** 선택한 부품의 상세(늘 있는 알림 영역 — 처음 고를 때도 화면 읽기 프로그램이 읽는다). hint: 고른 부품이 없을 때 안내 */
export function VehiclePartDetail({ parts = PROVISIONAL_PARTS, selectedId = null, onSelect, hint }: ListProps & { hint?: string }) {
  const selected = parts.find((p) => p.id === selectedId) ?? null
  const rows = selected ? describePart(selected) : []
  const state = rows.find((r) => r.label === '현재 상태')
  const updated = rows.find((r) => r.label === '최근 갱신')
  return (
    <div className="vd-part-detail-live" aria-live="polite">
      <div className="vd-part-detail-head">
        <h3>{selected && <VehiclePartIcon id={selected.id} />}{selected?.name ?? '부품 상세'}</h3>
        {selected && <PartBadge tone={selected.tone} />}
        {selected && onSelect && (
          <button type="button" className="text-button" onClick={() => onSelect(null)}>선택 해제</button>
        )}
      </div>
      {selected ? (
        <div className="vd-part-detail">
          <dl className="vd-part-metrics">
            <div><dt>현재 상태</dt><dd>{state?.value}</dd></div>
            <div><dt>최근 갱신</dt><dd>{updated?.value}</dd></div>
            <div><dt>판정 근거</dt><dd>{selected.note ?? '상태 정보 없음'}</dd></div>
            <div><dt>로그 연결</dt><dd title={OHT_PART_LOG_TYPES[selected.id].join(' · ')}>이벤트 {OHT_PART_LOG_TYPES[selected.id].length}종</dd></div>
          </dl>
        </div>
      ) : (
        <div className="vd-part-placeholder"><p>{hint ?? '모형 또는 부품 목록에서 부품을 선택하세요.'}</p></div>
      )}
    </div>
  )
}
