// 개발용 차량 로그 출처(DSH-514): Vite 개발 서버 플러그인(frontend/dev/simLogsPlugin.ts)에서 시뮬레이터 로그를 위치 이벤트로 받는다.
// MapPage가 import.meta.env.DEV일 때만 동적으로 불러오므로 운영 빌드에는 들어가지 않는다.
// 4단계에서 같은 이벤트 모양(PositionEvent)을 조회 API 출처로 만들면 계산 · 재생은 그대로다.
import type { PositionEvent } from './normalize.ts'
import { emptyStats, type PositionSource, type SourceStats } from './sources.ts'

export interface DevRun {
  run: string
  vehicles: number
}

export interface DevRunHeader {
  run: string
  stats: {
    files: number
    lines: number
    invalidLines: number
    invalidEvents: Record<string, number>
    positionEvents: number
    statusThinned: number
    waitThinned: number
    duplicates: number
    ms: number
  }
}

async function getJson<T>(url: string, signal: AbortSignal): Promise<T> {
  const res = await fetch(url, { signal, cache: 'no-store' })
  const body = (await res.json().catch(() => null)) as (T & { error?: string; message?: string }) | null
  if (!res.ok || body === null) throw new Error(body?.message ?? `개발 서버 응답 오류(HTTP ${res.status})`)
  return body
}

export function fetchDevRuns(signal: AbortSignal): Promise<DevRun[]> {
  return getJson<DevRun[]>('/__dev/sim-runs', signal)
}

/**
 * 실행 폴더의 이벤트를 묶음 단위로 받는다(NDJSON). 묶음마다 onBatch를 기다려 주므로, 받는 쪽이 그 사이 화면에 양보할 수 있다.
 * @returns 첫 줄(실행 정보 · 읽기 통계)
 */
export async function streamDevRunEvents(
  run: string,
  signal: AbortSignal,
  onBatch: (events: PositionEvent[]) => Promise<void> | void,
): Promise<DevRunHeader> {
  const res = await fetch(`/__dev/sim-events?run=${encodeURIComponent(run)}`, { signal, cache: 'no-store' })
  if (!res.ok || !res.body) {
    const body = (await res.json().catch(() => null)) as { message?: string } | null
    throw new Error(body?.message ?? `개발 서버 응답 오류(HTTP ${res.status})`)
  }
  const reader = res.body.pipeThrough(new TextDecoderStream()).getReader()
  let header: DevRunHeader | null = null
  const take = async (line: string) => {
    if (!line) return
    const o: unknown = JSON.parse(line)
    if (!header) {
      header = o as DevRunHeader
      return
    }
    if (!Array.isArray(o)) throw new Error('개발 서버 응답 형식이 맞지 않습니다')
    await onBatch(o as PositionEvent[])
  }
  let buf = ''
  try {
    for (;;) {
      const { value, done } = await reader.read()
      if (done) break
      buf += value
      let nl: number
      while ((nl = buf.indexOf('\n')) >= 0) {
        const line = buf.slice(0, nl)
        buf = buf.slice(nl + 1)
        await take(line)
      }
    }
    // 마지막 줄에 개행이 없어도 읽는다
    await take(buf)
  } finally {
    // 오류 · 중단으로 빠져나와도 응답 스트림을 닫는다(정상 종료 뒤에는 아무 일도 하지 않음)
    reader.cancel().catch(() => {})
  }
  if (!header) throw new Error('개발 서버 응답이 비어 있습니다')
  return header
}

/** 개발용 로그 출처(공통 모양). 개발 서버가 시각순 · 중복 제거해 보내므로 받은 묶음을 그대로 넘긴다. */
export function createDevSource(run: string): PositionSource {
  return {
    kind: 'dev',
    label: run,
    async stream(signal, onBatch, onProgress) {
      const t0 = performance.now()
      let rows = 0
      try {
        const header = await streamDevRunEvents(run, signal, async (batch) => {
          if (signal.aborted) throw new DOMException('aborted', 'AbortError')
          rows += batch.length
          onProgress?.({ requests: 0, rows, step: '개발 서버' })
          await onBatch(batch)
        })
        // 본문을 이미 다 받은 뒤 누른 취소는 스트림 오류가 되지 않는다 — 여기서 확인해 완료로 넘기지 않는다
        if (signal.aborted) return { outcome: 'cancelled', message: '불러오기를 취소했습니다. 받은 일부는 쓰지 않습니다.', stats: { ...emptyStats(), rows } }
        const s = header.stats
        const stats: SourceStats = {
          rows: s.lines,
          positionEvents: s.positionEvents,
          invalidEvents: { ...s.invalidEvents, ...(s.invalidLines ? { line: s.invalidLines } : {}) },
          duplicates: s.duplicates,
          requests: 0,
          pageDuplicates: 0,
          bytes: 0,
          ms: Math.round(performance.now() - t0),
        }
        if (s.positionEvents === 0) return { outcome: 'empty', message: '이 실행 폴더에 위치 이벤트가 없습니다.', stats }
        return { outcome: 'complete', stats, notes: [`개발 서버가 줄인 상태 송신 ${s.statusThinned.toLocaleString()} · 통과 대기 반복 ${s.waitThinned.toLocaleString()}`] }
      } catch (e) {
        const stats = { ...emptyStats(), rows, ms: Math.round(performance.now() - t0) }
        if (signal.aborted) return { outcome: 'cancelled', message: '불러오기를 취소했습니다. 받은 일부는 쓰지 않습니다.', stats }
        return { outcome: 'failed', message: e instanceof Error ? e.message : '로그를 불러오지 못했습니다', stats }
      }
    },
  }
}
