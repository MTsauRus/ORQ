// DSH-514 전체 관제 OHT 상세 관제 화면의 차량 요약(화면과 분리 — Node 시험). 위치 계산 결과(LivePosition)와 수신 상태만 쓴다.
// 장비가 보고한 상태(DSH-505)가 아직 없으므로 '운행 상태'는 위치 계산기의 판단이라고 밝히고, 데이터에 없는 값은 지어내지 않고 '확인 불가'로 둔다.
// 런타임 import는 같은 폴더 · 상위 순수 모듈 · 부품 계약(oht3d/ohtParts.ts — three.js 없는 순수 모듈)만.
import { OHT_PARTS, OHT_PART_TONE_STYLE, type OhtPartId, type OhtPartTone } from '../oht3d/ohtParts.ts'
import type { LivePosition, StopReason } from './live.ts'
import type { LiveFeedState, VehicleFeedStatus } from './liveFeed.ts'
import { POSITION_KIND_LABEL, vehicleStateStyle } from './style.ts'
import type { RailMapIndex } from '../railMapIndex.ts'

export const UNKNOWN = '확인 불가'

export interface SummaryRow {
  label: string
  value: string
  /** 값의 근거 · 주의(작은 글씨) */
  note?: string
  /** 값이 없음(회색) */
  unknown?: boolean
  /** 좁은 칸(상세 요약 칸)에 쓰는 짧은 값. 없으면 value */
  short?: string
}

export interface VehicleSummary {
  vehicleId: string
  /** 지도에 위치가 있는지(없으면 사라졌거나 아직 소식 없음) */
  present: boolean
  /** 운행 상태 색(위치 계산 결과) */
  stateColor: string | null
  rows: SummaryRow[]
}

export const STOP_REASON_LABEL: Record<StopReason, string> = {
  'wait-node': '구간 대기 노드에서 멈춤',
  ambiguous: '갈림길 — 어느 쪽으로 갔는지 근거 없음, 노드에서 멈춤',
  'dead-end': '나가는 레일 없음',
  'max-links': '예측 상한(링크 수)',
}

/** 연결 상태(수신 모듈) — 위치를 믿을 수 있는지 */
export const FEED_STATE_LABEL: Record<LiveFeedState, { label: string; tone: 'ok' | 'warn' | 'muted' }> = {
  idle: { label: '연결 전', tone: 'muted' },
  connecting: { label: '연결 중', tone: 'warn' },
  syncing: { label: '처음 상태 받는 중', tone: 'warn' },
  live: { label: '실시간', tone: 'ok' },
  resyncing: { label: '다시 맞추는 중', tone: 'warn' },
  reconnecting: { label: '연결 끊김 · 다시 연결 중', tone: 'warn' },
  stopped: { label: '연결 종료', tone: 'muted' },
}

const two = (n: number) => String(n).padStart(2, '0')
/** 화면 시각(브라우저 시간대) HH:MM:SS */
export function clock(t: number): string {
  const d = new Date(t)
  return `${two(d.getHours())}:${two(d.getMinutes())}:${two(d.getSeconds())}`
}

export function ago(now: number, t: number): string {
  const s = Math.max(0, Math.round((now - t) / 1000))
  if (s < 60) return `${s}초 전`
  const m = Math.floor(s / 60)
  return m < 60 ? `${m}분 ${s % 60}초 전` : `${Math.floor(m / 60)}시간 ${m % 60}분 전`
}

/** 자리 → 노드 · 링크 설명과 베이(맵에 있으면) */
export function describePlace(index: RailMapIndex, p: LivePosition): { where: string; bay: string | null } {
  if ('node' in p.place) {
    const id = p.place.node
    const links = [...(index.linksFrom.get(id) ?? []), ...(index.linksTo.get(id) ?? [])]
    const bays = [...new Set(links.map((l) => l.bay).filter((b): b is string => b !== null))]
    return { where: `노드 ${id}`, bay: bays.length === 1 ? bays[0] : null }
  }
  const l = index.linkById.get(p.place.link)
  const from = l ? ` · 노드 ${l.from}에서 ${(p.place.offset / 1000).toFixed(1)} m` : ''
  return { where: `링크 ${p.place.link}${from}`, bay: l?.bay ?? null }
}

/**
 * 요약 표. now는 서버 시각 추정(수신 모듈) — '몇 초 전'을 로그 시각 기준으로 맞춘다.
 * feed: 이 차량의 수신 상태(순번 · 마지막 이벤트 시각 · 오래됨). 없으면 그 칸은 확인 불가.
 * displayDelayMs: 수신 모듈의 표시 지연(LiveFeed.displayDelayMs — 0 = 끔, NaN = 추정 중). 생략하면 '표시 지연' 행을 넣지 않는다.
 */
export function summarizeVehicle(index: RailMapIndex, vehicleId: string, position: LivePosition | undefined, feed: VehicleFeedStatus | null, now: number, displayDelayMs?: number): VehicleSummary {
  const rows: SummaryRow[] = [{ label: '차량 ID', value: vehicleId }]
  if (!position) {
    rows.push(
      { label: '현재 위치', value: UNKNOWN, unknown: true, note: '지도에 이 차량의 위치가 없습니다(아직 소식이 없거나 목록에서 빠짐)' },
      { label: '베이', value: UNKNOWN, unknown: true },
      { label: '운행 상태', value: UNKNOWN, unknown: true },
      { label: '현재 속도', value: UNKNOWN, unknown: true },
      { label: '마지막 관측', value: UNKNOWN, unknown: true },
      lastLogRow(feed, undefined, now),
      ...delayRows(displayDelayMs),
      { label: '위치 근거', value: UNKNOWN, unknown: true },
    )
    return { vehicleId, present: false, stateColor: null, rows }
  }
  const { where, bay } = describePlace(index, position)
  const st = vehicleStateStyle(position.state)
  rows.push(
    { label: '현재 위치', value: where, note: placeNote(position) },
    bay ? { label: '베이', value: bay } : { label: '베이', value: UNKNOWN, unknown: true, note: '맵에서 이 자리의 베이를 하나로 정할 수 없음' },
    {
      label: '운행 상태',
      value: st.label,
      note: `위치 계산 결과(로그로 판단) — 장비가 보고한 상태가 아님${position.stopReason ? ` · ${STOP_REASON_LABEL[position.stopReason]}` : ''}`,
    },
    position.velocity !== undefined
      ? { label: '현재 속도', value: `${(position.velocity / 1000).toFixed(2)} m/s`, note: '마지막 상태 송신의 속도(관측값)' }
      : { label: '현재 속도', value: UNKNOWN, unknown: true, note: '상태 송신 속도 없음' },
    { label: '마지막 관측', value: `${clock(position.observedAt)} (${ago(now, position.observedAt)})`, note: '위치를 직접 알려 준 로그의 시각' },
    lastLogRow(feed, position, now),
    ...delayRows(displayDelayMs),
    { label: '위치 근거', value: POSITION_KIND_LABEL[position.kind], note: position.kind === 'commanded' ? '명령받은 목적지 — 실제 위치 아님' : undefined },
  )
  return { vehicleId, present: true, stateColor: st.color, rows }
}

/** 위치 칸 설명: 관측 그대로인지, 마지막 관측 뒤 얼마나 밀었는지, 예측 상한으로 멈췄는지 */
function placeNote(p: LivePosition): string | undefined {
  if (p.extrapolatedMm > 0) return `마지막 관측 뒤 ${(p.extrapolatedMm / 1000).toFixed(1)} m 진행한 것으로 추정한 자리${p.predictionLimited ? ' · 예측 상한이 지나 더 밀지 않음' : ''}`
  if (p.predictionLimited) return '마지막 관측 자리(예측 상한이 지나 더 밀지 않음)'
  if (p.kind === 'estimated') return '추정한 자리'
  return undefined
}

function lastLogRow(feed: VehicleFeedStatus | null, position: LivePosition | undefined, now: number): SummaryRow {
  const t = feed?.lastEventTime ?? position?.lastHeardAt
  if (t === undefined) return { label: '마지막 로그 수신', value: UNKNOWN, unknown: true }
  const stale = feed?.stale ? ' · 오래됨(보여 주는 시각 기준 무수신 — 지도와 같은 판정)' : ''
  return { label: '마지막 로그 수신', value: `${clock(t)} (${ago(now, t)})`, short: ago(now, t), note: `이 차량의 마지막 로그 발생 시각 — 실제 받은 로그 기준(위치 · 무수신은 표시 지연만큼 늦은 시각 기준)${stale}` }
}

/**
 * '표시 지연' 행: 실시간 위치를 수집 지연만큼 늦춰 보여 주는 정도(DSH-514 §25). 위치 · 운행 상태 · 무수신이 모두 이 시각 기준이라
 * "지금 보이는 자리가 몇 초 전인가"를 함께 알려 준다. 생략(undefined)이면 행 없음(재생 · 시험).
 */
export function delayRows(displayDelayMs: number | undefined): SummaryRow[] {
  if (displayDelayMs === undefined) return []
  if (Number.isNaN(displayDelayMs))
    return [{ label: '표시 지연', value: '추정 중', short: '추정 중', unknown: true, note: '도착 지연 표본을 모으는 중 — 곧 정해집니다' }]
  if (displayDelayMs <= 0) return [{ label: '표시 지연', value: '없음', short: '없음', note: '받은 로그를 바로 보여 줌(표시 지연 끔)' }]
  const sec = `${(displayDelayMs / 1000).toFixed(1)}초`
  return [{
    label: '표시 지연', value: sec, short: sec,
    note: `수집이 늦는 만큼 위치를 ${sec} 늦춰 보여 줌(멈춤 · 튐 방지) — 위치 · 운행 상태 · 무수신 판정이 모두 ${sec} 전 기준`,
  }]
}

/**
 * 부품 상태 한 줄. 부품 ID · 상태 값은 3D 모델과 같은 계약(oht3d/ohtParts.ts — OhtPartId · OhtPartTone)을 쓴다.
 * DSH-527: 부품 상태 API 응답을 devices/partStatus.ts 가 이 모양으로 바꾼다.
 */
export interface PartStatus {
  id: OhtPartId
  name: string
  tone: OhtPartTone
  /** 상태를 마지막으로 확인한 시각(ms). 근거가 없으면 없음 */
  updatedAt?: number
  /** 판정 근거 · 설명 */
  note?: string
}

/** 부품 상태를 아직 받지 못했을 때(이름 · 순서는 부품 계약 그대로, 상태는 모두 확인 불가) */
export const PROVISIONAL_PARTS: readonly PartStatus[] = OHT_PARTS.map((p) => ({ id: p.id, name: p.name, tone: 'unknown' }))

/**
 * 선택한 부품의 상세 행(화면과 분리 — Node 시험). 알 수 없는 값은 지어내지 않는다:
 * 상태 근거가 없으면 '확인할 수 없음'(이유는 note), 갱신 시각이 없으면 '—', 부품별 로그는 로그에 부품 식별자가 없어 연결하지 않는다.
 */
export function describePart(part: PartStatus, now?: number): SummaryRow[] {
  const known = part.tone !== 'unknown'
  return [
    { label: '부품', value: part.name },
    { label: '현재 상태', value: OHT_PART_TONE_STYLE[part.tone].label, unknown: !known },
    known
      ? { label: '상태 확인', value: '가능', note: part.note }
      : { label: '상태 확인', value: '확인할 수 없음', unknown: true, note: part.note ?? '부품 상태를 아직 받지 못함' },
    part.updatedAt !== undefined
      ? { label: '최근 갱신', value: now !== undefined ? `${clock(part.updatedAt)} (${ago(now, part.updatedAt)})` : clock(part.updatedAt) }
      : { label: '최근 갱신', value: '—', unknown: true },
    { label: '부품별 로그', value: '연결 안 됨', unknown: true, note: '로그에 부품 식별자가 없어 부품별로 거르지 않음 — 아래 최근 로그는 차량 전체' },
  ]
}

/**
 * 상세 화면의 선택 부품은 {차량, 부품} 한 상태로 둔다 — 지금 보이는 차량과 다르면 선택 없음.
 * 다른 차량으로 바꾸면 따로 지우지 않아도 이전 차량의 선택이 사라지고, 같은 차량(2D ↔ 3D 지도 전환)이면 그대로다.
 */
export interface PartSelection {
  vehicleId: string | null
  partId: OhtPartId | null
}

export function selectedPartFor(sel: PartSelection, vehicleId: string | null): OhtPartId | null {
  return vehicleId !== null && sel.vehicleId === vehicleId ? sel.partId : null
}

/**
 * 고른 차량이 바뀌거나 상세 화면이 닫히면(vehicleId null) 선택을 실제로 지운다 — 숨기기만 하면 A → B → A로 돌아왔을 때 A의 옛 선택이 되살아난다.
 * 바뀔 것이 없으면 같은 객체를 돌려준다(화면이 렌더 중에 비교해 그때만 상태를 바꾼다)
 */
export function partSelectionFor(sel: PartSelection, vehicleId: string | null): PartSelection {
  return sel.vehicleId === null || sel.vehicleId === vehicleId ? sel : { vehicleId: null, partId: null }
}

/** 상세 화면 가운데 열 맨 위 요약 칸: 요약 표에서 그대로 뽑는다(새 값을 계산하지 않음) — [칸 이름, 요약 표 항목] */
export const SUMMARY_CHIPS = [
  ['위치', '현재 위치'],
  ['속도', '현재 속도'],
  ['최근 로그', '마지막 로그 수신'],
  ['운행 상태', '운행 상태'],
] as const

/** 요약 칸 한 개: value · note · unknown은 요약 표 그대로(칸의 툴팁), short는 칸에 보이는 짧은 값 */
export type SummaryChip = SummaryRow & { short: string }

/**
 * 요약 칸 4개(이름만 짧게, 값 · 근거 · 확인 불가는 요약 표 그대로). 요약 표에 없는 항목은 확인 불가.
 * 칸이 좁아 보이는 값(short)만 줄인다(DSH-518): 위치는 베이가 하나로 정해지면 베이, 최근 로그는 경과 시간. 새 값을 계산하지 않는다.
 */
export function summaryChips(summary: VehicleSummary): SummaryChip[] {
  const bay = summary.rows.find((x) => x.label === '베이' && !x.unknown)
  return SUMMARY_CHIPS.map(([label, from]) => {
    const r = summary.rows.find((x) => x.label === from)
    if (!r) return { label, value: UNKNOWN, unknown: true, short: UNKNOWN }
    const short = label === '위치' && bay && !r.unknown ? bay.value : (r.short ?? r.value)
    return { ...r, label, short }
  })
}
