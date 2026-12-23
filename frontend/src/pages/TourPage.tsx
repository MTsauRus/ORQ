import { useCallback, useEffect, useMemo, useRef, useState, type ReactNode } from 'react'
import { ApiError } from '../api'
import { loadDevices, DEVICE_REFRESH_MS } from '../devices/loadDevices'
import { controlIds, mapControls } from '../devices/controlState'
import { stepRotation } from '../devices/rotation'
import { usePolling } from '../devices/usePolling'
import { callEndpoint, map3dEndpoint } from '../http/endpoints'
import { describeMapError, fetchRailMap } from '../map/mapApi'
import type { RailMapIndex } from '../map/railMapIndex'
import type { RailMap } from '../http/types/map'
import { hoistArrivals, startLiveWorker, type LiveWorkerHandle } from '../map/tour/liveWorkerClient'
import { acquireLiveSession } from '../map/position/liveSession'
import { createFramePacer } from '../map/position/framePacer'
import { perfSample } from '../map/perfProbe'
import { applyControl, listedOnly } from '../map/position/motionCounts'
import { loadSource } from '../map/position/useLiveVehicles'
import { indexMap3d, type Map3dIndex } from '../map/tour/map3d'
import { TOUR_LIST_FPS, TOUR_MAX_FPS, TourEngine } from '../map/tour/tourEngine'
import type { OhtPartId } from '../map/oht3d/ohtParts'
import { AlertTracker, type TourAlert } from '../map/tour/alerts'
import { TourAlerts, TourHelp, TourLogsPanel, TourPartsPanel, TourStepButtons } from './TourVehiclePanels'
import { useDeviceParts } from '../devices/useDeviceParts'
import TourModal from './TourModal'
import { MainStateTransfers } from '../map/tour/transfer'
import TourMinimap from './TourMinimap'
import TourVehicleSearch, { type VehicleEntry } from './TourVehicleSearch'
import StatusStrip from '../layout/StatusStrip'
import '../styles/vehicle-detail.css'
import '../styles/tour.css'
import '../styles/hmi.css'

// DSH-531 실시간 관제(3D, 예전 이름 '3D 견학'): 레일과 실시간 OHT 가 있는 장면을 걷거나 날며(마인크래프트식) 본다. 차량을 누르면 따라 탄다(Esc 로 내림).
// 맵 = 레일 맵(실시간 위치 계산용) + map3d(레일 높이 · 곡선 — 규칙으로 정한 근사, 실제 공장 모양 아님). 차량 위치는 전체 관제와 같은 실시간 세션,
// 관제 색은 장비 상태 API(5초)를 이 화면이 직접 받아 붙인다. three.js 와 함께 메뉴를 열 때만 불러온다(App 의 lazy).

type State =
  | { kind: 'loading' }
  | { kind: 'error'; title: string; message: string }
  | { kind: 'ready'; rail: RailMapIndex; railMap: RailMap; map3d: Map3dIndex; assumptions: string[] }

function describeMap3dError(e: unknown): string {
  if (e instanceof ApiError) {
    switch (e.code) {
      case 'MAP3D_NOT_CONFIGURED':
        return '3D 맵 파일이 설정되지 않았습니다. 서버에 OHT_MAP3D_PATH(oht.map3d.path)를 지정해 주세요.'
      case 'MAP3D_STALE':
        return '3D 맵 파일이 지금 레일 맵과 다른 맵으로 만들어졌습니다. bench/map3d/build_map3d.py 로 다시 만들어 주세요.'
      case 'MAP3D_INVALID':
        return `3D 맵 파일 형식이 맞지 않습니다(${e.message}).`
      case 'MAP3D_UNAVAILABLE':
        return `3D 맵 파일을 읽을 수 없습니다(${e.message}).`
    }
  }
  return describeMapError(e)
}

/**
 * 도구 막대 로그 검색 · 오류 · 통계의 옆 판 내용(App 이 가진 검색 상태 그대로 — 닫았다 열어도 조건 · 결과가 남는다).
 * openDevice: 그 기기를 3D 에서 고른다(판 닫음), openSearch: 그 기기 · 구간으로 로그 검색 판을 연다(검색 조건은 App 이 넣는다)
 */
export interface TourModals {
  search: (h: { openDevice: (id: string) => void }) => ReactNode
  errors: (h: { openDevice: (id: string) => void }) => ReactNode
  stats: (h: { openSearch: () => void }) => ReactNode
}

type ModalKind = 'search' | 'errors' | 'stats' | 'map'
const MODAL_TITLE: Record<ModalKind, string> = { search: '로그 검색', errors: '오류', stats: '통계', map: '2D 지도' }
/** 도구 막대 단추: text 는 보이는 글자, label 은 읽기 프로그램 · 자동화가 쓰는 이름(바꾸지 않는다) */
const TOOLS: { kind: ModalKind; text: string; label: string }[] = [
  { kind: 'search', text: '로그 검색', label: '전체 로그 검색' },
  { kind: 'errors', text: '오류', label: '지금 발생한 에러 모아보기' },
  { kind: 'stats', text: '통계', label: '통계 모아보기' },
]

/** 모달 내용(App 이 준 화면) */
function ModalContent({ kind, modals, onOpenDevice, onOpenSearch }: { kind: Exclude<ModalKind, 'map'>; modals: TourModals; onOpenDevice: (id: string) => void; onOpenSearch: () => void }) {
  return kind === 'stats' ? modals.stats({ openSearch: onOpenSearch }) : modals[kind]({ openDevice: onOpenDevice })
}

export default function TourPage({ modals }: { modals?: TourModals }) {
  const [state, setState] = useState<State>({ kind: 'loading' })
  const [reload, setReload] = useState(0)
  const canvasRef = useRef<HTMLCanvasElement>(null)
  const engineRef = useRef<TourEngine | null>(null)
  const [ride, setRide] = useState<string | null>(null)
  /** 따라 타는 차량(장비 목록에서 빠져도 남긴다) — 프레임 루프가 읽는다 */
  const rideRef = useRef<string | null>(null)
  useEffect(() => {
    rideRef.current = ride
  }, [ride])
  const devices = usePolling(loadDevices, DEVICE_REFRESH_MS)
  /** 관제 상태(장비 상태 API 5초) — 프레임 루프가 읽는다 */
  const controls = useRef<ReturnType<typeof mapControls> | null>(null)
  const deviceRows = devices.data?.devices
  useEffect(() => {
    controls.current = deviceRows ? mapControls(deviceRows) : null
  }, [deviceRows])
  /** 이재(FOUP 집기 · 놓기) 진행: 장비 상태 API 의 MAIN 상태(LOADING · UNLOADING, 5초)로 단계표를 흘린다 — 엔진이 읽는다 */
  const [transfers] = useState(() => new MainStateTransfers())
  useEffect(() => {
    if (deviceRows) transfers.setMainStates(new Map(deviceRows.map((r) => [r.deviceId, r.mainState])), performance.now())
  }, [deviceRows, transfers])
  /** 이상 기기(번호 순) — ‹ › 로 넘긴다 */
  const abnormalIds = useMemo(
    () => (deviceRows ? [...controlIds(deviceRows, 'abnormal')].sort((a, b) => a.localeCompare(b, undefined, { numeric: true })) : []),
    [deviceRows],
  )
  /** 출처 — 로그 연결 표시용(개발용 가짜 차량은 저장 로그와 잇지 않는다, 발생기 브리지 차량은 발생기 장비 ID 그대로) */
  const [sourceInfo, setSourceInfo] = useState<{ mock: boolean; linked: boolean }>({ mock: false, linked: true })
  /** 고른 부품(기기마다 — 기기를 바꾸면 처음으로) */
  const [partSel, setPartSel] = useState<{ id: string | null; part: OhtPartId | null }>({ id: null, part: null })
  const part = partSel.id === ride ? partSel.part : null
  /** 고른 기기 부품 상태 — 왼쪽 부품 목록과 오른쪽 부품 상세가 같이 쓴다(한 번만 받는다) */
  const deviceParts = useDeviceParts(ride)
  /** 도움말(조작) 켜고 끄기 */
  const [helpOpen, setHelpOpen] = useState(false)
  /** 차량 번호 표시(가까운 차량만) 켜고 끄기 */
  const [labels, setLabels] = useState(false)
  /** 고른 기기의 상세 패널(왼쪽 부품 · 오른쪽 로그) 켜고 끄기 — 기본은 꺼짐, '상세' 단추를 눌렀을 때만 보인다(사용자 요청 2026-11-16) */
  const [showInfo, setShowInfo] = useState(false)
  /** 현황(전체 차량 · 관제 상태별 수 — 예전 위쪽 막대) 켜고 끄기. 기본 꺼짐(사용자 요청 2026-11-17) */
  const [showStatus, setShowStatus] = useState(false)
  /** 전체화면: 문서 전체를 전체화면으로 하고 이 화면이 창 전체를 덮는다(사이드바 · 위 막대 가림). 로그 상세 창(body 에 붙는 모달)도 그 위에 뜬다. 나가기는 같은 단추 · Esc */
  const [full, setFull] = useState(false)
  useEffect(() => {
    const sync = () => setFull(document.fullscreenElement !== null)
    document.addEventListener('fullscreenchange', sync)
    return () => {
      document.removeEventListener('fullscreenchange', sync)
      if (document.fullscreenElement) void document.exitFullscreen().catch(() => undefined)
    }
  }, [])
  const toggleFull = useCallback(() => {
    if (document.fullscreenElement) void document.exitFullscreen().catch(() => undefined)
    else void document.documentElement.requestFullscreen().catch(() => undefined)
  }, [])
  const labelHost = useRef<HTMLDivElement>(null)
  useEffect(() => {
    engineRef.current?.setLabels(labels, labelHost.current)
  }, [labels, state])
  /** 열린 판(로그 검색 · 오류 · 통계 · 2D 지도) — 열려 있는 동안 3D 조작(WASD · 마우스)을 멈춘다 */
  const [modal, setModal] = useState<ModalKind | null>(null)
  const closeModal = useCallback(() => setModal(null), [])
  /** 미니맵이 엔진을 읽는다(엔진은 맵이 준비된 뒤 만들어진다) */
  const getEngine = useCallback(() => engineRef.current, [])
  /** 기기 목록이 열려 있는 동안 3D 를 TOUR_LIST_FPS 로(-1 이면 TOUR_MAX_FPS 그대로) */
  const listOpenChange = useCallback((open: boolean) => engineRef.current?.setFrameCap(open ? TOUR_LIST_FPS : TOUR_MAX_FPS), [])
  /** 기기 번호 검색 대상: 지금 3D 에 있는 차량 + 장비 상태 목록 */
  const rowsRef = useRef(deviceRows)
  useEffect(() => {
    rowsRef.current = deviceRows
  }, [deviceRows])
  const vehicleList = useCallback((): VehicleEntry[] => {
    const out = new Map<string, string | null>()
    engineRef.current?.forEachVehicle((id, _x, _z, color) => out.set(id, color))
    for (const r of rowsRef.current ?? []) if (!out.has(r.deviceId)) out.set(r.deviceId, null)
    return [...out].map(([id, color]) => ({ id, color }))
  }, [])
  /** 모달에서 기기를 누름: 모달을 닫고 3D 에서 그 기기를 고른다(기기 번호 검색도 같다) */
  const openFromModal = useCallback((id: string) => {
    setModal(null)
    setRide(id)
    engineRef.current?.setMode('ride', id)
  }, [])
  useEffect(() => {
    engineRef.current?.setInputEnabled(modal === null)
  }, [modal])
  /** 이상 알림(장비 상태 API 5초마다 정상 → 이상이 된 기기) */
  const [tracker] = useState(() => new AlertTracker())
  const [alerts, setAlerts] = useState<TourAlert[]>([])
  // 새 장비 목록을 받으면(5초) 그때 한 번 알림을 갱신한다(렌더 중 비교 — 같은 목록이면 다시 하지 않는다)
  const [seenRows, setSeenRows] = useState(deviceRows)
  if (deviceRows && deviceRows !== seenRows) {
    setSeenRows(deviceRows)
    // 시각은 응답의 기준 시각(asOf) — 렌더 중 Date.now 를 부르지 않는다
    setAlerts([...tracker.update(deviceRows, Date.parse(devices.data?.asOf ?? '') || 0)])
  }
  useEffect(() => {
    if (!alerts.length) return
    const t = window.setInterval(() => setAlerts([...tracker.expire(Date.now())]), 5000)
    return () => window.clearInterval(t)
  }, [alerts.length, tracker])
  /** 차량을 고르고 그 차량을 따라 탄다(3D 에서 누름 · ‹ › · 알림 카드). 실시간 위치에 없으면 패널만 연다 */
  const select = (id: string) => {
    setRide(id)
    engineRef.current?.setMode('ride', id)
  }
  /** 패널 닫기(✕ · Esc): 그 기기 바로 아래(바닥 눈높이)로 내려와 올려다본다 */
  const close = () => engineRef.current?.leaveRide()
  const step = (dir: 1 | -1) => {
    const next = stepRotation(abnormalIds, ride, dir)
    if (next) select(next)
  }

  useEffect(() => {
    const ac = new AbortController()
    Promise.all([fetchRailMap(ac.signal), callEndpoint(map3dEndpoint, undefined, ac.signal)])
      .then(([rail, m3]) => setState({ kind: 'ready', rail: rail.index, railMap: rail.map, map3d: indexMap3d(m3), assumptions: m3.assumptions }))
      .catch((e: unknown) => {
        if (ac.signal.aborted) return
        const is3d = e instanceof ApiError && e.code.startsWith('MAP3D_')
        setState({ kind: 'error', title: is3d ? '3D 맵을 불러오지 못했습니다' : '레일 맵을 불러오지 못했습니다', message: describeMap3dError(e) })
      })
    return () => ac.abort()
  }, [reload])

  // 엔진 · 실시간 세션: 맵이 준비되면 한 번
  useEffect(() => {
    if (state.kind !== 'ready' || !canvasRef.current) return
    const engine = new TourEngine(canvasRef.current, state.map3d)
    engineRef.current = engine
    // 이재 그림 속도를 시연 생성기 --transfer-speed 와 맞춘다(map3d demo.transferSpeed, 없으면 1)
    transfers.setSpeed(state.map3d.map.demo?.transferSpeed ?? 1)
    engine.setTransferSource(transfers)
    // 개발 빌드만: 측정 도구가 LOD 대수 · 시점을 읽고 옮긴다
    if (import.meta.env.DEV) (globalThis as { __tour?: TourEngine }).__tour = engine
    engine.onModeChange = (m) => {
      if (m !== 'ride') setRide(null)
    }
    engine.onPickVehicle = (id) => setRide(id)
    engine.onRequestMap = () => setModal((m) => (m === 'map' ? null : 'map'))
    let cancelled = false
    let release: (() => void) | null = null
    // 갱신 1번이 가벼우면(최근 평균 2.5 ms 미만) 매 프레임 갱신해 화면 주사율만큼 부드럽게,
    // 무거우면(5,000대) 전체 관제 지도처럼 초당 약 30번(초당 60번이면 메인 스레드가 꽉 찬다)
    const pacer = createFramePacer()
    let updateMs = 0
    let liveWorker: LiveWorkerHandle | null = null
    if (loadSource) {
      void loadSource().then((source) => {
        if (cancelled) return
        // 위치 수신 · 계산은 워커에서(liveWorker.ts — 메인 스레드는 그리기만). 워커를 못 쓰는 환경이면 예전처럼 이 스레드에서.
        // 주소에 ?tourWorker=off 면 워커를 끈다(다시 빌드하지 않고 전후 비교)
        const useWorker = typeof Worker !== 'undefined' && new URLSearchParams(window.location.search).get('tourWorker') !== 'off'
        if (useWorker) {
          setSourceInfo({ mock: source.mock === true && source.key !== 'dev-gen', linked: source.logsLinked !== false || source.key === 'dev-gen' })
          // 이재 호이스트 로그(TRF/LIFT_ORDER · LIFT_SAMPLE)를 받으면 이재 그림이 로그 값대로 그린다
          // 워커는 표시 지연을 거쳐(차량 자리와 같은 화면 시각) 보낸다. 한 묶음 안 발생 시각 차이는 받은 시각에 되살린다(hoistArrivals)
          const w = startLiveWorker(state.railMap, undefined, (items) => {
            const at = hoistArrivals(items, performance.now())
            items.forEach(([id, act, target], i) => transfers.hoist(id, Number.isNaN(act) ? null : act, Number.isNaN(target) ? null : target, at[i]))
          })
          liveWorker = w
          let usedAt = -1
          const frame = (now: number) => {
            if (cancelled) return
            requestAnimationFrame(frame)
            const fresh = w.lastAt !== usedAt
            // 새 프레임이 왔거나, 갱신이 가벼우면(300대 등) 매 프레임 — 그린 자리가 계산 자리를 따라가는 부드럽게가 프레임마다 이어진다
            if (!fresh && updateMs >= 2.5) return
            pacer.due(now)
            usedAt = w.lastAt
            const t0 = performance.now()
            const c = controls.current
            const positions = w.positions()
            if (import.meta.env.DEV) (globalThis as { __tourPositions?: unknown }).__tourPositions = positions
            // 워커 프레임 시각을 넘긴다 — 엔진이 같은 프레임인지 알고, 프레임 사이를 레일 위로 잇는다(tourEngine · vehiclePlacer)
            engine.setVehicles(source.mock ? positions : applyControl(listedOnly(positions, c, rideRef.current), c), w.lastAt)
            const ms = performance.now() - t0
            updateMs = updateMs * 0.9 + ms * 0.1
            pacer.record(ms)
            perfSample('tour-vehicles', ms)
          }
          requestAnimationFrame(frame)
          return
        }
        const lease = acquireLiveSession(state.rail, source)
        release = lease.release
        setSourceInfo({ mock: source.mock === true && source.key !== 'dev-gen', linked: source.logsLinked !== false || source.key === 'dev-gen' })
        const frame = (now: number) => {
          if (cancelled) return
          requestAnimationFrame(frame)
          // pacer.due 는 매 프레임 불러 주사율 추정을 이어 간다
          const due = pacer.due(now)
          if (!due && updateMs >= 2.5) return
          const t0 = performance.now()
          const c = controls.current
          const positions = lease.session.positions()
          // 개발 빌드만: 측정 도구가 차량 자리 · 상태를 읽는다
          if (import.meta.env.DEV) (globalThis as { __tourPositions?: unknown }).__tourPositions = positions
          // 개발용 가짜 출처는 차량 ID 가 장비 목록과 맞지 않아(목록에 없으면 빠짐) 관제 색 · 거르기 없이 운행 상태 색으로 그린다
          engine.setVehicles(source.mock ? positions : applyControl(listedOnly(positions, c, rideRef.current), c))
          const ms = performance.now() - t0
          updateMs = updateMs * 0.9 + ms * 0.1
          pacer.record(ms)
          // 개발 빌드만 기록(측정 도구 bench/frontend/lag TOUR 가 읽는다)
          perfSample('tour-vehicles', ms)
        }
        requestAnimationFrame(frame)
      })
    }
    return () => {
      cancelled = true
      liveWorker?.stop()
      release?.()
      engine.dispose()
      engineRef.current = null
    }
  }, [state, transfers])

  if (state.kind !== 'ready') {
    return (
      <div className="tour-message" role="status">
        {state.kind === 'loading' && <span>3D 맵을 불러오는 중…</span>}
        {state.kind === 'error' && (
          <>
            <strong>{state.title}</strong>
            <span>{state.message}</span>
            <button
              type="button"
              className="button"
              onClick={() => {
                setState({ kind: 'loading' })
                setReload((n) => n + 1)
              }}
            >
              다시 시도
            </button>
          </>
        )}
      </div>
    )
  }

  return (
    <div className={`tour-stage ${full ? 'tour-full' : ''}`}>
      <canvas ref={canvasRef} className="tour-canvas" tabIndex={0} aria-label="실시간 관제 3D 화면" />
      <div ref={labelHost} className="tour-labels" aria-hidden="true" />
      {!loadSource && <div className="tour-notice">실시간 위치 출처가 없어 차량을 그리지 않습니다.</div>}
      {/* 알림은 왼쪽 위에 떠 있다(사용자 요청 2026-11-16) — 부품 패널은 그 아래 고정 자리(카드 수에 따라 밀리지 않게, 리뷰 2026-11-13) */}
      <div className="tour-alerts-float">
        <TourAlerts
          list={alerts}
          onOpen={(id) => {
            setAlerts([...tracker.dismiss(alerts.find((a) => a.deviceId === id)?.key ?? '')])
            select(id)
          }}
          onDismiss={(key) => setAlerts([...tracker.dismiss(key)])}
        />
      </div>
      <div className="tour-left-col">
        {ride && showInfo && (
          <TourPartsPanel
            deviceId={ride}
            abnormal={abnormalIds.includes(ride)}
            part={part}
            onPart={(p) => setPartSel({ id: ride, part: p })}
            onClose={close}
            deviceParts={deviceParts}
          />
        )}
      </div>
      {ride && showInfo && (
        <TourLogsPanel
          deviceId={ride}
          part={part}
          onPart={(p) => setPartSel({ id: ride, part: p })}
          deviceParts={deviceParts}
          linked={sourceInfo.linked}
          mock={sourceInfo.mock}
        />
      )}
      {ride && <TourStepButtons count={abnormalIds.length} onStep={step} />}
      {showStatus && (
        <div className="tour-status">
          <StatusStrip className="tour-status-strip" />
        </div>
      )}
      {/* 도구 막대 하나(글자 단추): 기기 목록 | 모아보기(지도 · 검색 · 오류 · 통계) | 화면 표시(현황 · 상세 · 번호) | 도움말 · 전체화면.
          열린 화면은 .open(채움), 켠 표시는 .on(아래 줄) — styles/tour.css */}
      <div className="tour-toolbar" role="toolbar" aria-label="실시간 관제 도구">
        {/* 따라 타는 중이면 막대 맨 앞에 그 기기(사용자 요청 2026-11-17). Esc · 닫기로 내리면 사라진다 */}
        {ride && (
          <div className="tour-tool-group tour-riding" role="status">
            <span className="tour-riding-lamp" aria-hidden="true" />
            <strong>{ride}</strong> 따라가는 중…
          </div>
        )}
        <div className="tour-tool-group">
          <TourVehicleSearch list={vehicleList} onPick={openFromModal} onOpenChange={listOpenChange} />
        </div>
        <div className="tour-tool-group" role="group" aria-label="모아보기">
          <button
            type="button"
            className={`tour-tool ${modal === 'map' ? 'open' : ''}`}
            aria-pressed={modal === 'map'}
            onClick={() => setModal((m) => (m === 'map' ? null : 'map'))}
            aria-label="2D 지도"
          >
            2D 지도
          </button>
          {modals &&
            TOOLS.map((t) => (
              <button
                key={t.kind}
                type="button"
                className={`tour-tool ${modal === t.kind ? 'open' : ''}`}
                aria-pressed={modal === t.kind}
                onClick={() => setModal((m) => (m === t.kind ? null : t.kind))}
                aria-label={t.label}
              >
                {t.text}
              </button>
            ))}
        </div>
        <div className="tour-tool-group" role="group" aria-label="화면 표시">
          <button
            type="button"
            className={`tour-tool tour-latch ${showStatus ? 'on' : ''}`}
            aria-pressed={showStatus}
            onClick={() => setShowStatus((v) => !v)}
            aria-label="현황 표시"
          >
            현황
          </button>
          {ride && (
            <button
              type="button"
              className={`tour-tool tour-latch ${showInfo ? 'on' : ''}`}
              aria-pressed={showInfo}
              onClick={() => setShowInfo((v) => !v)}
              aria-label="기기 상세정보 표시"
            >
              상세
            </button>
          )}
          <button
            type="button"
            className={`tour-tool tour-latch ${labels ? 'on' : ''}`}
            aria-pressed={labels}
            onClick={() => setLabels((v) => !v)}
            aria-label="차량 번호 표시"
          >
            번호
          </button>
        </div>
        <div className="tour-tool-group">
          <button
            type="button"
            className={`tour-tool ${helpOpen ? 'open' : ''}`}
            aria-pressed={helpOpen}
            onClick={() => setHelpOpen((v) => !v)}
            aria-label="조작 도움말"
          >
            도움말
          </button>
          <button
            type="button"
            className={`tour-tool ${full ? 'on' : ''}`}
            aria-pressed={full}
            onClick={toggleFull}
            title={full ? '전체화면 나가기(Esc)' : '전체화면'}
            aria-label="전체화면"
          >
            전체화면
          </button>
        </div>
      </div>
      <TourHelp open={helpOpen} />
      {modal === 'map' && (
        <TourModal title={MODAL_TITLE.map} fit onClose={closeModal}>
          <TourMinimap
            getEngine={getEngine}
            selected={ride}
            onPickVehicle={openFromModal}
            onPickPoint={(x, z) => {
              setModal(null)
              engineRef.current?.moveTo(x, z)
            }}
          />
        </TourModal>
      )}
      {modal && modal !== 'map' && modals && (
        <TourModal title={MODAL_TITLE[modal]} onClose={closeModal}>
          <ModalContent kind={modal} modals={modals} onOpenDevice={openFromModal} onOpenSearch={() => setModal('search')} />
        </TourModal>
      )}
    </div>
  )
}
