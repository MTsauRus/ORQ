// DSH-514 레일 맵 조회. 같은 출처의 /api/v1/map(개발: Vite proxy, compose: nginx proxy).
// 맵은 빌드에 넣지 않고 실행 중에만 받는다(대외비). 응답은 브라우저 캐시에 남기지 않는다(no-store).
// 같은 맵을 쓰는 화면(전체 관제 · 맵 정보)이 화면을 옮길 때마다 다시 받지 않도록, 검사 · 색인까지 끝낸 결과를 이 탭의 메모리에만 한 벌 둔다.
// 브라우저 저장소(localStorage · sessionStorage · IndexedDB)에는 넣지 않는다. 새로고침하면 다시 받는다.
// 런타임 import는 확장자를 붙인다(Node 검사 스크립트 check-map-cache.ts가 이 파일을 그대로 부른다).
import { ApiError } from '../http/client.ts'
import { callEndpoint, railMapEndpoint } from '../http/endpoints.ts'
import type { RailMap } from './model.ts'
import { indexRailMap, type RailMapIndex } from './railMapIndex.ts'
import { MapContractError } from './validate.ts'

export { MapContractError }

/** 응답을 검사하고 번호 색인까지 만든 맵. 렌더러는 이것만 받는다. */
export interface LoadedRailMap {
  map: RailMap
  index: RailMapIndex
}

export const RAIL_MAP_PATH = '/api/v1/map'

/** 요청 경로(쿼리 포함)별 공통 요청 하나 */
interface SharedRequest {
  promise: Promise<LoadedRailMap>
  controller: AbortController
  settled: boolean
  /** 아직 결과를 기다리는 호출자 수 */
  waiters: number
}

/**
 * 받는 중이면 진행 중인 요청을, 받았으면 끝난 요청을 그대로 나눠 쓴다(같은 결과 객체 — 다시 검사 · 색인하지 않음).
 * 실패한 요청은 지워 다음 호출이 다시 요청하게 하고, 무효화한 뒤 끝난 옛 요청은 새 항목을 건드리지 못한다(항목 동일성으로 확인).
 */
const shared = new Map<string, SharedRequest>()

/**
 * 레일 맵(검사 · 색인 포함). signal은 이 호출자만의 취소다 — 한 화면이 사라져 취소해도 같은 맵을 기다리는 다른 화면은 그대로 받는다.
 * 받는 중에 기다리는 호출자가 모두 취소하면 다음 틱에 공통 요청도 취소하고 지운다(예전처럼 화면을 떠나면 요청을 멈추고,
 * 멈춘 요청이 남아 다음 진입을 막지 않게). 같은 틱 안의 다시 마운트(개발 모드 StrictMode · 화면 전환)는 그 요청에 다시 붙는다.
 * path: 맵 식별자 · 조건이 생기면 쿼리까지 넣은 경로. 경로가 다르면 따로 받는다.
 */
export function fetchRailMap(signal: AbortSignal, path: string = RAIL_MAP_PATH): Promise<LoadedRailMap> {
  if (signal.aborted) return Promise.reject(signal.reason)
  let entry = shared.get(path)
  if (!entry) {
    const controller = new AbortController()
    const mine: SharedRequest = { promise: requestRailMap(path, controller.signal), controller, settled: false, waiters: 0 }
    shared.set(path, mine)
    mine.promise.then(
      () => {
        mine.settled = true
      },
      () => {
        mine.settled = true
        if (shared.get(path) === mine) shared.delete(path)
      },
    )
    entry = mine
  }
  return join(path, entry, signal)
}

/** 공통 캐시를 비운다(path를 주면 그 경로만). 받는 중인 옛 요청은 그 요청을 기다리던 호출자에게만 결과를 준다 */
export function invalidateRailMap(path?: string): void {
  if (path === undefined) shared.clear()
  else shared.delete(path)
}

/** 캐시를 비우고 서버에서 다시 받는다(맵 파일을 바꾼 뒤 등 명시적 새로고침) */
export function reloadRailMap(signal: AbortSignal, path: string = RAIL_MAP_PATH): Promise<LoadedRailMap> {
  invalidateRailMap(path)
  return fetchRailMap(signal, path)
}

/** 호출자 하나의 대기. 이 호출자의 취소는 이 호출자에게만 거절로 돌아간다 */
function join(path: string, entry: SharedRequest, signal: AbortSignal): Promise<LoadedRailMap> {
  entry.waiters++
  return new Promise<LoadedRailMap>((resolve, reject) => {
    let done = false
    const leave = () => {
      if (done) return false
      done = true
      entry.waiters--
      signal.removeEventListener('abort', onAbort)
      return true
    }
    const onAbort = () => {
      if (!leave()) return
      reject(signal.reason)
      if (entry.waiters === 0 && !entry.settled) setTimeout(() => dropIfAbandoned(path, entry), 0)
    }
    signal.addEventListener('abort', onAbort, { once: true })
    entry.promise.then(
      (v) => {
        if (leave()) resolve(v)
      },
      (e: unknown) => {
        if (leave()) reject(e)
      },
    )
  })
}

/** 받는 중인데 기다리는 호출자가 없으면 요청을 멈추고 지운다 */
function dropIfAbandoned(path: string, entry: SharedRequest) {
  if (entry.waiters > 0 || entry.settled) return
  if (shared.get(path) === entry) shared.delete(path)
  entry.controller.abort()
}

/**
 * DSH-530: 공통 요청 계층(http/endpoints.ts railMapEndpoint — no-store · 검사 parseRailMap)으로 받는다.
 * 나눠 쓰기는 위 shared가 하므로 요청 계층의 나눠 쓰기 · 재시도는 끈 정의를 쓴다. 성공 응답이 JSON이 아니면 예전처럼 형식 오류로 알린다.
 */
async function requestRailMap(path: string, signal: AbortSignal): Promise<LoadedRailMap> {
  let map: RailMap
  try {
    map = await callEndpoint(railMapEndpoint, { path }, signal)
  } catch (e) {
    if (e instanceof ApiError && e.kind === 'parse') throw new MapContractError('$', 'JSON이 아님')
    throw e
  }
  return { map, index: indexRailMap(map) }
}

/** 화면에 보여 줄 한 줄 설명. 경로 · 맵 값은 넣지 않는다. */
export function describeMapError(e: unknown): string {
  if (e instanceof MapContractError) return `${e.message} — 서버와 화면의 맵 형식 버전이 다를 수 있습니다.`
  if (e instanceof ApiError) {
    switch (e.code) {
      case 'MAP_NOT_CONFIGURED':
        return '맵 파일이 설정되지 않았습니다. 서버에 OHT_MAP_PATH(oht.map.path)를 지정해 주세요.'
      case 'MAP_UNAVAILABLE':
        return `맵 파일을 읽을 수 없습니다(${e.message}).`
      case 'MAP_INVALID':
        return `맵 파일 형식이 맞지 않습니다(${e.message}).`
      default:
        return `맵을 불러오지 못했습니다(${e.code}: ${e.message}).`
    }
  }
  return e instanceof Error ? e.message : '맵을 불러오지 못했습니다.'
}
