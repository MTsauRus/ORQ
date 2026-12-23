// DSH-514 전체 관제 2D · 3D 지도에 실시간 차량을 붙이는 hook. 지도 손잡이(RailMapCanvasHandle — 2D · 3D 공통)에
// 매 프레임 공통 세션(liveSession.ts)의 위치를 넘기고, 선택한 차량을 두 탭이 같이 쓰게 한다. 화면 · 렌더러 · 계산기는 그대로 쓴다.
// 실시간 출처(DSH-516부터): 기본은 서버 실시간 위치 API(apiLiveSource — 운영 빌드 · 개발 서버 모두, 수집된 실제 로그).
// 개발 서버에서만 VITE_LIVE_MOCK으로 바꿀 수 있다 — 1은 화면 안(메모리) 가짜 서버, sse는 개발용 가짜 SSE 서버(scripts/live-sse-dev-server.ts),
// gen은 OHT 로그 발생기 브리지(scripts/live-gen-bridge.ts — DSH-531, 표시 지연 자동),
// off는 실시간 차량 없음(실시간 API가 없는 옛 백엔드에 붙일 때). 가짜 출처는 화면에 '개발용 가짜 데이터'로 표시된다.
import { useEffect, useMemo, useRef, useState, useSyncExternalStore, type RefObject } from 'react'
import type { RailMapCanvasHandle } from '../RailMapCanvas'
import type { RailMapIndex } from '../railMapIndex'
import type { MapSelection } from '../scene'
import {
  acquireLiveSession,
  closeAllLiveSessions,
  getMapControlStates,
  getMapStateFilter,
  getSelectedLiveVehicle,
  liveMapDrawPaused,
  setSelectedLiveVehicle,
  subscribeMapFocus,
  subscribeSelectedLiveVehicle,
  takeMapFocus,
  type LiveSource,
} from './liveSession'
import { perfSample } from '../perfProbe'
import { createFramePacer } from './framePacer'
import { applyControl, filterByControl, listedOnly } from './motionCounts'

// 운영 빌드에서는 DEV가 false라 가짜 출처 분기와 그 모듈이 통째로 빠지고 실시간 API 출처만 남는다
const devChoice = import.meta.env.DEV ? import.meta.env.VITE_LIVE_MOCK : undefined
/** 실시간 출처 불러오기(없으면 null) — 지도 hook 과 3D 견학 화면(DSH-531)이 같이 쓴다 */
export const loadSource: (() => Promise<LiveSource>) | null =
  devChoice === '1'
    ? () => import('./devLiveSource').then((m) => m.devLiveSource)
    : devChoice === 'sse'
      ? () => import('./devSseLiveSource').then((m) => m.devSseLiveSource)
      : devChoice === 'gen'
      ? () => import('./devSseLiveSource').then((m) => m.devGenLiveSource)
      : devChoice === 'off'
        ? null
        : () => import('./apiLiveSource').then((m) => m.apiLiveSource)

/** 실시간 출처가 있는지(없으면 차량 · 상세 화면이 없다 — 화면은 이 값으로 상세 화면 코드를 불러올지 정한다) */
export const liveVehiclesEnabled = loadSource !== null

if (loadSource && typeof window !== 'undefined') {
  // 페이지를 떠나면 유예 시간을 기다리지 않고 바로 끊는다
  window.addEventListener('pagehide', closeAllLiveSessions)
}

export interface LiveVehicles {
  /** 실시간 출처가 있는지(없으면 차량을 그리지 않는다) */
  enabled: boolean
  /** 지도에 넘길 선택(선택한 차량만, 노드 · 링크는 고르지 않는다) */
  selection: MapSelection | null
  onSelect(s: MapSelection | null): void
  /** '전체 보기': 따라가기를 놓고 전체 맵에 맞춘다(돌아가는 카메라 이동 중이면 그 이동이 끝난 뒤 다시 맞추고 따라가기를 걸지 않는다) */
  fitAll(): void
}

/**
 * index가 생기면(맵을 받은 뒤) 공통 세션에 붙어 매 프레임 canvas.setVehicles(지금 위치)를 부른다.
 * 화면이 떠나면 세션에서 떨어지고 차량을 지운다. 연결은 세션이 유예 시간 동안 유지하므로 2D ↔ 3D 전환에 다시 연결하지 않는다.
 *
 * 차량을 고르면 상세 관제 화면이 지도 영역을 바로 덮는다 — 덮는 동안은 지도에 위치를 넘기지 않는다(그리기 멈춤, 수신은 계속).
 * 상세 화면을 닫으면(전체 맵으로 돌아가기 · Esc) 다음 프레임부터 다시 그리고, 방금 본 차량의 최신 위치로 부드럽게 옮겨 간 뒤 따라간다
 * (기존 focusVehicle · follow — 위치가 없으면 기다리다 포기하고 시점을 그대로 둔다. 임의 좌표로 옮기지 않음).
 */
export function useLiveVehicles(
  canvas: RefObject<RailMapCanvasHandle | null>,
  index: RailMapIndex | null,
  /** 지도를 감싼 요소. 주면 화면 밖에 있는 동안(아래 표를 보려고 스크롤) 위치 계산 · 그리기를 쉰다(DSH-529) */
  stage?: RefObject<HTMLElement | null>,
): LiveVehicles {
  const selected = useSyncExternalStore(subscribeSelectedLiveVehicle, getSelectedLiveVehicle)
  /** 이 지도 화면에서 상세 화면으로 보고 있는 차량(닫히면 그 차량으로 옮겨 간다) */
  const shown = useRef<string | null>(null)
  /** 돌아가는 카메라 이동 중(그 사이 '전체 보기'를 누르면 fitAfter) */
  const returning = useRef<{ fitAfter: boolean } | null>(null)

  useEffect(() => {
    if (!loadSource || !index) return
    let cancelled = false
    let release: (() => void) | null = null
    let raf = 0
    /** 마지막으로 차량을 넘긴 지도(떠날 때 지운다) */
    let drawn: RailMapCanvasHandle | null = null
    // DSH-529: 지도가 화면에 한 픽셀이라도 보이는지. 안 보이면 프레임마다 하던 위치 계산 · 그리기를 건너뛴다(다시 보이면 다음 프레임에 최신 위치)
    let onScreen = true
    const el = stage?.current ?? null
    const io = el && typeof IntersectionObserver !== 'undefined'
      ? new IntersectionObserver((entries) => {
          onScreen = entries.some((e) => e.isIntersecting)
        })
      : null
    if (el && io) io.observe(el)
    // DSH-529: 계산 · 그리기가 무거우면 초당 30번으로(framePacer.ts)
    const pacer = createFramePacer()
    void loadSource().then((source) => {
      if (cancelled) return
      const lease = acquireLiveSession(index, source)
      release = lease.release
      const frame = (now: number) => {
        raf = requestAnimationFrame(frame)
        // 상세 관제 화면이 지도를 덮는 동안: 위치 계산 · 지도에 넘기기(= 2D · 3D 다시 그리기)만 건너뛴다.
        // 세션(lease)은 붙잡은 채라 연결 · 수신 · 유예 시간은 그대로고, 상세 화면은 0.5초마다 같은 세션에서 직접 읽는다.
        // 돌아오면 다음 프레임에 최신 위치를 넘긴다(시점은 지도 마운트 · 크기가 그대로라 유지)
        if (liveMapDrawPaused() || !onScreen || !pacer.due(now)) return
        const t0 = performance.now()
        drawn = canvas.current
        // 전체 관제 상태 필터(DSH-524): 고른 관제 상태인 차량만 그린다(상세로 고른 차량은 남김)
        // OHT 색 = 상단 바 관제 상태 색(DSH-524). DSH-529: 색은 객체를 복사하지 않고 그 자리에 붙인다(applyControl)
        // DSH-530 위치 계산 시간(개발 빌드만 기록 — 측정 도구가 읽는다)
        const p0 = performance.now()
        const positions = lease.session.positions()
        perfSample('positions', performance.now() - p0)
        // FIX-1112: 장비 상태 목록에 없는 차량(5분 넘게 조용함)은 그리지 않는다(상세로 고른 차량은 남김)
        const controls = getMapControlStates()
        const keep = getSelectedLiveVehicle()
        drawn?.setVehicles(filterByControl(applyControl(listedOnly(positions, controls, keep), controls), getMapStateFilter(), keep))
        pacer.record(performance.now() - t0)
      }
      raf = requestAnimationFrame(frame)
    })
    return () => {
      cancelled = true
      cancelAnimationFrame(raf)
      io?.disconnect()
      drawn?.setVehicles([])
      release?.()
    }
  }, [canvas, index, stage])

  // 상세 화면을 닫으면 그 차량의 최신 위치로 옮겨 간 뒤 계속 따라간다(지도 화면마다 — 2D · 3D 손잡이가 같다). 기존 카메라 이동 · 따라가기를 그대로 쓴다:
  // 따라가기는 사용자가 지도를 끌거나 확대 · 회전하면 놓는다(untilUserMove), '전체 보기'는 지도 화면이 따라가기를 놓고 맞춘다.
  // 위치가 없으면 focusVehicle이 기다리다 포기(false) — 옮기지도 따라가지도 않는다. 수신이 끊기면 마지막 위치(계산기가 멈춘 자리)에 머문다.
  // 고르는 동안은 지도가 덮여 있어 옮기지 않고, 이전 따라가기를 놓는다
  useEffect(() => {
    const h = canvas.current
    if (!loadSource || !index || !h) return
    if (selected !== null) {
      shown.current = selected
      h.follow(null)
      return
    }
    const id = shown.current
    if (id === null) return
    shown.current = null
    let alive = true
    const r = { fitAfter: false }
    returning.current = r
    h.follow(null)
    void h.focusVehicle(id).then((ok) => {
      if (returning.current === r) returning.current = null
      if (!alive) return
      // 이동 중에 '전체 보기'를 눌렀다 — 이동 프레임이 맞춘 시점을 덮었으므로 다시 맞추고 따라가지 않는다
      if (r.fitAfter) h.fit()
      else if (ok) h.follow(id, { untilUserMove: true })
    })
    return () => {
      alive = false
      if (returning.current === r) returning.current = null
    }
  }, [canvas, index, selected])

  // DSH-524 기기 검색: 그 차량 위치로 확대해 옮긴 뒤 따라간다(상세 화면을 닫을 때와 같은 이동 · 따라가기 — 끌거나 확대하면 놓는다).
  // 위치가 없으면 옮기지 않고 요청한 쪽에 false 를 돌려준다. 지도가 준비되기 전에 온 요청은 준비되면 가져간다
  useEffect(() => {
    if (!loadSource || !index) return
    let alive = true
    const run = () => {
      const h = canvas.current
      if (!h) return
      const req = takeMapFocus()
      if (!req) return
      const r = { fitAfter: false }
      returning.current = r
      h.follow(null)
      void h.focusVehicle(req.id).then((ok) => {
        if (returning.current === r) returning.current = null
        if (!alive) return req.resolve(false)
        if (r.fitAfter) h.fit()
        else if (ok) h.follow(req.id, { untilUserMove: true })
        req.resolve(ok && !r.fitAfter)
      })
    }
    run()
    const off = subscribeMapFocus(run)
    return () => {
      alive = false
      off()
    }
  }, [canvas, index])

  // '전체 보기' 버튼용(누를 때만 부른다 — 렌더 중에 ref를 읽지 않게 메모하지 않는다)
  const fitAll = () => {
    const h = canvas.current
    if (!h) return
    h.follow(null)
    h.fit()
    if (returning.current) returning.current.fitAfter = true
  }

  const picked = useMemo(
    () => ({
      enabled: loadSource !== null,
      selection: selected ? ({ kind: 'vehicle', id: selected } as MapSelection) : null,
      // 차량을 누르면 그 차량의 상세 관제 화면. 빈 곳 · 레일은 고르지 않는다
      onSelect: (s: MapSelection | null) => {
        if (s?.kind === 'vehicle') setSelectedLiveVehicle(String(s.id))
      },
    }),
    [selected],
  )
  return { ...picked, fitAll }
}

/**
 * DSH-524 기기 상세의 지도 확대 보기: 전체 관제 지도와 같은 실시간 세션의 차량을 모두 그리고(상세가 지도를 덮어도 멈추지 않음 · 상태 필터 없음),
 * 그 차량 쪽으로 distanceM 까지 가까이 옮긴 뒤 계속 따라간다(누르기 · 끌기 · 확대로 놓지 않음, refocus 는 다시 가까이 옮긴다).
 * 위치가 없으면 기다리다 포기하고 시점을 그대로 둔다(false — 화면이 안내).
 */
/** 기기 상세 확대를 다시 해 보는 횟수(1초 간격) — 이만큼 못 찾으면 '위치를 찾지 못했습니다' */
const FOCUS_RETRIES = 15

export function useVehicleCloseUp(
  canvas: RefObject<RailMapCanvasHandle | null>,
  index: RailMapIndex | null,
  vehicleId: string,
  distanceM: number,
): { refocus(): void; found: boolean | null } {
  useEffect(() => {
    if (!loadSource || !index) return
    let cancelled = false
    let release: (() => void) | null = null
    let raf = 0
    let drawn: RailMapCanvasHandle | null = null
    // DSH-529: 전체 지도와 같은 프레임 예산 · 색 붙이기(객체 복사 없음)
    const pacer = createFramePacer()
    void loadSource().then((source) => {
      if (cancelled) return
      const lease = acquireLiveSession(index, source)
      release = lease.release
      const frame = (now: number) => {
        raf = requestAnimationFrame(frame)
        if (!pacer.due(now)) return
        const t0 = performance.now()
        drawn = canvas.current
        const controls = getMapControlStates()
        drawn?.setVehicles(applyControl(listedOnly(lease.session.positions(), controls, getSelectedLiveVehicle()), controls))
        pacer.record(performance.now() - t0)
      }
      raf = requestAnimationFrame(frame)
    })
    return () => {
      cancelled = true
      cancelAnimationFrame(raf)
      drawn?.setVehicles([])
      release?.()
    }
  }, [canvas, index])

  const [found, setFound] = useState<{ id: string; ok: boolean } | null>(null)
  // 다시 붙기(버튼): 번호만 올려 아래 효과를 다시 돌린다 — 렌더 중에 ref 를 읽지 않게
  const [attempt, setAttempt] = useState(0)
  useEffect(() => {
    const h = canvas.current
    if (!index || !h) return
    let alive = true
    let retry = 0
    h.follow(null)
    const tryFocus = (n: number) => {
      void h.focusVehicle(vehicleId, { distanceM }).then((ok) => {
        if (!alive) return
        // 늘 따라간다 — 상세는 그 기기를 보는 화면이라, 부품을 누르거나(누르는 순간 지도는 '끌기 시작'으로 본다) 확대해도 놓지 않는다.
        // 옮기는 중에 눌러 이동이 멈춰도(ok=false) 따라가기는 건다(위치가 없으면 따라갈 것이 없을 뿐)
        h.follow(vehicleId)
        // 위치가 아직 없거나(새로 고침 직후 — 표시 지연만큼 늦게 온다) 누르기로 이동이 멈추면 1초 뒤 다시 가까이 옮긴다
        if (!ok && n < FOCUS_RETRIES) {
          retry = window.setTimeout(() => tryFocus(n + 1), 1000)
          return
        }
        setFound({ id: vehicleId, ok })
      })
    }
    tryFocus(0)
    return () => {
      alive = false
      window.clearTimeout(retry)
    }
  }, [canvas, index, vehicleId, distanceM, attempt])
  return { refocus: () => setAttempt((n) => n + 1), found: found && found.id === vehicleId ? found.ok : null }
}
