import { fetchDeviceSummary } from '../api'
import { healthCells } from '../devices/deviceList'
import { usePolling } from '../devices/usePolling'
import type { ControlState } from '../devices/controlState'

// DSH-513 상단 현황(모든 화면 공통). DSH-524: 전체 차량 + 관제 상태 이상 · 주행 · 구간 대기 · 무수신(장비 상태 API /devices/summary 의 health · counts).
// 관제 상태는 서버가 실시간 위치 토픽으로 받은 MAIN 상태 변경 · 알람으로 메모리에서 판정한다(DB 조회 없음, 5초마다 · 화면이 보일 때만).
// 판정 보류 · 옛 서버(health 없음)면 '—'와 안내. 가상 값은 넣지 않는다.

const DEVICE_REFRESH_MS = 5_000
const loadDeviceSummary = (signal: AbortSignal) => fetchDeviceSummary(signal)

/** onPick: 칸을 누름 — 그 관제 상태(전체 차량은 '')로 거른 전체 관제를 연다 */
export default function StatusStrip({ onPick, className }: { onPick?: (state: ControlState | '') => void; className?: string }) {
  const { data, error } = usePolling(loadDeviceSummary, DEVICE_REFRESH_MS)
  const cells = healthCells(data)
  const totalTitle = error ? `장비 상태 API 응답 없음 — ${error}` : !data ? '장비 상태 API 조회 중' : data.thresholds?.activeWindowMs
          ? `최근 ${Math.round(data.thresholds.activeWindowMs / 60_000)}분 안에 로그를 보낸 장비 수`
          : '로그를 보낸 장비 수'
  const why = error
    ? `장비 상태 API 응답 없음 — ${error}`
    : !data
      ? '장비 상태 API 조회 중'
      : data.judgement === 'hold'
        ? '판정 보류(실시간 재생 중 · 소비 중단 또는 저장 지연) — 건수를 셀 수 없습니다'
        : !data.health
          ? '서버가 관제 상태를 주지 않습니다(장비 상태 API health 없음 — 서버 갱신 필요)'
          : data.receiptSource === 'store'
            ? '실시간 위치를 쓰지 못해 MAIN 상태 · 알람 · 오류 비율을 모릅니다 — 이상은 셀 수 없고 무수신만 셉니다'
            : null

  // onPick 이 없으면(실시간 관제 안 현황) 칸은 누르는 단추가 아니라 표시만
  const Cell = onPick ? 'button' : 'div'
  return (
    <div className={`top-stats${className ? ` ${className}` : ''}`} aria-label="현황">
      <div className="top-stat-group" aria-live="polite">
        <Cell type={onPick ? 'button' : undefined} className={`top-stat ${data ? '' : 'pending'}`} title={onPick ? `${totalTitle}\n누르면 전체 관제(필터 없음)` : totalTitle} onClick={onPick ? () => onPick('') : undefined}>
          <span className="top-stat-label">전체 차량</span>
          <strong>{data ? data.counts.total.toLocaleString() : '—'}</strong>
        </Cell>
      </div>
      <div className={`top-stat-group health ${error ? 'error' : ''}`} aria-live="polite">
        {cells.map((c) => (
          <Cell type={onPick ? 'button' : undefined} key={c.key} className={`top-stat ${c.count === null ? 'pending' : c.key === 'abnormal' && c.count > 0 ? 'alarm' : ''}`}
            title={`${c.label}: ${c.rule}${why ? `\n${why}` : ''}${onPick ? `\n누르면 전체 관제에서 ${c.label} 기기만` : ''}`} onClick={onPick ? () => onPick(c.key as ControlState) : undefined}>
            <span className="dot" style={{ background: c.color }} />
            <span className="top-stat-label">{c.label}</span>
            <strong>{c.count === null ? '—' : c.count.toLocaleString()}</strong>
          </Cell>
        ))}
        {error && <small className="top-stat-unit">응답 없음</small>}
      </div>
    </div>
  )
}
