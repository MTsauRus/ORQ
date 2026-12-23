// 개발 전용(Node): data/ 아래 시뮬레이터 --map 실행 폴더를 읽어 위치 이벤트로 바꾼다(DSH-514).
// Vite 개발 서버 플러그인(simLogsPlugin)과 로컬 검증 스크립트가 같이 쓴다. 운영 빌드 · 브라우저 번들에는 들어가지 않는다.
// 로그 원문은 이 프로세스 안에서만 읽고, 밖으로는 위치 계산에 필요한 이벤트(번호 · 시각)만 내보낸다.
import { createReadStream, existsSync, lstatSync, readdirSync, realpathSync, statSync } from 'node:fs'
import path from 'node:path'
import { createInterface } from 'node:readline'

import { logLogger } from '../src/schema/names.ts'
import { normalizeRecord, sortAndDedupe, toEvent, type PositionEvent } from '../src/map/position/normalize.ts'

/** 위치 이벤트가 있는 파일 종류만 읽는다(SIDEA: 상태 · 통과 · 도착 · 경로, SIDEB: 주행 명령 실행, MAIN_A: 일시정지).
 *  실제 이름은 loadNames 뒤에 정해지므로 읽을 때 바꾼다 */
const wanted = () => new Set(['SIDEA', 'SIDEB', 'MAIN_A'].map(logLogger))
/** <종류>_<YYYYMMDD>_<HH> 모양의 파일 이름(계열 폴더 바로 아래). 아니면 부모 폴더 이름이 종류 */
const PREFIX_FILE = /^[A-Z][A-Z0-9_]*_\d{8}_\d{2}$/
/** 상태 송신을 이 간격보다 촘촘하면 줄인다(노드 · 다음 노드 · 목적지 · 정지 여부가 바뀐 것은 항상 남김) */
export const STATUS_THIN_MS = 2000
/** 줄인 줄의 '수신' 기록 간격 — 무수신 판단(10초)보다 충분히 짧게 */
export const HEARD_THIN_MS = 2000
/** 상태 송신 줄이기에서 같은 속도로 보는 폭(mm/s) */
export const VEL_STEP = 200

export interface RunInfo {
  /** data/ 기준 상대 경로 */
  run: string
  vehicles: number
}

export interface ReadStats {
  files: number
  lines: number
  /** JSON이 아니거나 최상위 키가 틀린 줄 */
  invalidLines: number
  /** 위치 이벤트인데 필요한 필드가 없거나 형식이 틀린 줄(필드 이름별) */
  invalidEvents: Record<string, number>
  positionEvents: number
  statusThinned: number
  /** 같은 노드 · 이유 · 막은 차량으로 이어지는 통과 대기 반복(약 0.1초마다)을 뺀 수 — 대기 구간은 시작 · 바뀜 · 허가만으로 같다 */
  waitThinned: number
  duplicates: number
  ms: number
}

const VEHICLE_DIR = /^[A-Za-z]+-\d+$/

function logTypeOf(file: string): string | null {
  const base = path.basename(file, '.jsonl')
  const parent = path.basename(path.dirname(file))
  if (PREFIX_FILE.test(base)) return base.split('_')[0]
  // <계열>/MAIN_A/20260105_09_MAIN_A.jsonl
  return parent
}

/** data 아래에서 차량 폴더(OHT-0001 …)를 가진 실행 폴더를 찾는다(깊이 4까지). */
export function listRuns(dataRoot: string): RunInfo[] {
  const out: RunInfo[] = []
  const walk = (dir: string, depth: number) => {
    let entries: string[]
    try {
      entries = readdirSync(dir)
    } catch {
      return
    }
    const vehicles = entries.filter((e) => VEHICLE_DIR.test(e) && statSync(path.join(dir, e)).isDirectory())
    if (vehicles.length) {
      out.push({ run: path.relative(dataRoot, dir), vehicles: vehicles.length })
      return
    }
    if (depth >= 4) return
    for (const e of entries) {
      const p = path.join(dir, e)
      // 심볼릭 링크는 따라가지 않는다(data 밖으로 나가지 않게)
      if (!e.startsWith('.') && lstatSync(p).isDirectory()) walk(p, depth + 1)
    }
  }
  walk(dataRoot, 0)
  return out.sort((a, b) => a.run.localeCompare(b.run))
}

/** 실행 폴더 경로를 data 루트 안으로 제한한다(../ 탈출 금지). */
export function resolveRun(dataRoot: string, run: string): string {
  const root = realpathSync(path.resolve(dataRoot))
  const inside = (p: string) => p === root || p.startsWith(root + path.sep)
  const dir = path.resolve(root, run)
  if (!inside(dir) || (existsSync(dir) && !inside(realpathSync(dir)))) throw new Error('run must be inside the data directory')
  return dir
}

export function filesOf(runDir: string): { vehicle: string; file: string; logType: string }[] {
  const out: { vehicle: string; file: string; logType: string }[] = []
  const want = wanted()
  for (const v of readdirSync(runDir).filter((e) => VEHICLE_DIR.test(e))) {
    const stack = [path.join(runDir, v)]
    while (stack.length) {
      const d = stack.pop()!
      for (const e of readdirSync(d)) {
        const p = path.join(d, e)
        const st = lstatSync(p)
        if (st.isSymbolicLink()) continue
        if (st.isDirectory()) stack.push(p)
        else if (e.endsWith('.jsonl')) {
          const t = logTypeOf(p)
          if (t && want.has(t)) out.push({ vehicle: v, file: p, logType: t })
        }
      }
    }
  }
  // 파일 경로 순(같은 종류는 시간대 파일 이름 순). 같은 밀리초 이벤트의 입력 순서가 디렉터리 읽기 순서에 따라 달라지지 않게 —
  // 저장된 로그 출처도 같은 기준(시각 · 파일 · 파일 안 위치)으로 정렬한다
  const key = (f: { file: string }) => f.file.replaceAll('\\', '/') // Windows 구분자도 / 기준(조회 API의 source와 같은 순서)
  return out.sort((a, b) => (key(a) < key(b) ? -1 : key(a) > key(b) ? 1 : 0))
}

/** 실행 폴더 내용이 바뀌었는지 판단하는 값(파일 수 · 크기 합 · 최신 수정 시각). 개발 서버 캐시용. */
export function runSignature(runDir: string): string {
  let size = 0
  let mtime = 0
  const files = filesOf(runDir)
  for (const f of files) {
    const st = statSync(f.file)
    size += st.size
    mtime = Math.max(mtime, st.mtimeMs)
  }
  return `${files.length}|${size}|${mtime}`
}

/**
 * 실행 폴더의 로그를 위치 이벤트로(정렬 · 중복 제거까지).
 * 상태 송신은 읽으면서 줄인다(차량 파일 안에서는 시각 순) — 1,000대 이상에서도 메모리에 전부 올리지 않게.
 * @param thin 상태 송신 줄이기(브라우저로 보낼 때 크기 절약). 검증 때는 끄고 비교할 수 있다
 */
export async function readRun(runDir: string, thin = true, statusThinMs = STATUS_THIN_MS): Promise<{ events: PositionEvent[]; stats: ReadStats }> {
  const t0 = performance.now()
  const files = filesOf(runDir)
  const stats: ReadStats = { files: files.length, lines: 0, invalidLines: 0, invalidEvents: {}, positionEvents: 0, statusThinned: 0, waitThinned: 0, duplicates: 0, ms: 0 }
  const events: PositionEvent[] = []
  const thinner = thin ? makeThinner(stats, statusThinMs) : null
  let seq = 0
  for (const f of files) {
    const rl = createInterface({ input: createReadStream(f.file, 'utf8'), crlfDelay: Infinity })
    for await (const line of rl) {
      if (!line) continue
      stats.lines++
      seq++
      let o: { time?: unknown; grp?: unknown; ev?: unknown; data?: unknown }
      try {
        o = JSON.parse(line)
      } catch {
        stats.invalidLines++
        continue
      }
      if (typeof o.time !== 'string' || typeof o.grp !== 'string' || typeof o.ev !== 'string') {
        stats.invalidLines++
        continue
      }
      const rec = { vehicleId: f.vehicle, logType: f.logType, time: o.time, grp: o.grp, ev: o.ev, data: (o.data ?? null) as Record<string, unknown> | null }
      const r = normalizeRecord(rec)
      if (!r.ok) {
        stats.invalidEvents[r.reason] = (stats.invalidEvents[r.reason] ?? 0) + 1
        continue
      }
      if (!r.body) continue
      const e = toEvent(rec, r.body, seq)
      if (!e) {
        stats.invalidEvents.time = (stats.invalidEvents.time ?? 0) + 1
        continue
      }
      if (!thinner) events.push(e)
      else for (const x of thinner(e)) events.push(x)
    }
  }
  const { events: out, duplicates } = sortAndDedupe(events)
  stats.duplicates = duplicates
  stats.positionEvents = out.length
  stats.ms = Math.round(performance.now() - t0)
  return { events: out, stats }
}

/**
 * 차량 · 파일 종류별로 상태 송신을 줄인다. 노드 · 다음 노드 · 목적지 · 정지/주행이 바뀌면 남기고, 그대로면 STATUS_THIN_MS에 하나.
 * 줄인 줄(상태 송신 · 통과 대기 반복)과 하트비트(heard)는 차량당 HEARD_THIN_MS에 하나만 '수신' 기록으로 남긴다. 입력은 차량 파일 안에서 시각 순이어야 한다.
 */
function makeThinner(stats: ReadStats, statusThinMs: number): (e: PositionEvent) => PositionEvent[] {
  const last = new Map<string, { t: number; key: string }>()
  const lastHeard = new Map<string, number>()
  /** 차량별 열린 통과 대기의 내용 · 시각(허가 · 도착이 오면 지움) */
  const openWait = new Map<string, { key: string; t: number }>()
  const heard = (e: PositionEvent): PositionEvent[] => {
    // 수신 기록은 차량당 1초에 하나면 된다(파일 종류와 무관)
    const k = e.v
    const h = lastHeard.get(k)
    if (h !== undefined && e.t - h < HEARD_THIN_MS && e.t >= h) return []
    lastHeard.set(k, e.t)
    return [{ k: 'heard', v: e.v, t: e.t, src: e.src, seq: e.seq }]
  }
  return (e) => {
    if (e.k === 'heard') return heard(e)
    if (e.k === 'pass-wait') {
      const key = `${e.node}|${e.by}|${e.holder}|${e.zcu}`
      const w = openWait.get(e.v)
      // 시각이 앞선 줄(다른 파일에서 온 것)은 줄이지 않는다
      if (w && w.key === key && e.t >= w.t) {
        stats.waitThinned++
        return heard(e)
      }
      openWait.set(e.v, { key, t: e.t })
      return [e]
    }
    if (e.k === 'pass-ok' || e.k === 'arrival') openWait.delete(e.v)
    if (e.k !== 'status') return [e]
    const k = `${e.v}|${e.src}`
    // 속도를 VEL_STEP 단위로 묶는다: 같은 칸이면 남은 거리가 거의 일정하게 줄어 보간으로 복원된다(가감속 중인 송신만 남김)
    const key = `${e.cur}|${e.next}|${e.dest}|${e.vel === null ? 'n' : e.vel > 0 ? Math.round(e.vel / VEL_STEP) : 's'}`
    const prev = last.get(k)
    if (prev && prev.key === key && e.t - prev.t < statusThinMs && e.t >= prev.t) {
      stats.statusThinned++
      return heard(e)
    }
    last.set(k, { t: e.t, key })
    return [e]
  }
}
