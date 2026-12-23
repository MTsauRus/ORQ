// Vite 개발 서버 전용 플러그인(DSH-514): data/ 아래 시뮬레이터 --map 로그를 위치 이벤트로 바꿔 화면에 준다.
// apply: 'serve'라 운영 빌드에는 없다. 읽는 범위는 data/ 안으로 제한하고, 로그 원문은 내보내지 않는다(번호 · 시각만).
//   GET /__dev/sim-runs               → [{ run, vehicles }]
//   GET /__dev/sim-events?run=<경로>   → NDJSON: 첫 줄 { run, stats }, 이어서 이벤트 묶음(배열) 한 줄씩(정렬 · 중복 제거 · 줄이기까지 끝난 것)
//   한 번에 큰 JSON을 보내면 브라우저가 파싱하는 동안 멈추므로 묶음으로 나눠 보낸다(차량 1,000대 이상).
import type { IncomingMessage, ServerResponse } from 'node:http'

import type { Plugin } from 'vite'

import { loadNames } from './loadNames.ts'
import { listRuns, readRun, resolveRun, runSignature } from './simLogs.ts'

/** 이벤트 묶음 크기 — 한 줄 파싱이 수 ms 안에 끝나는 정도 */
const BATCH = 5000

function sendLines(res: ServerResponse, lines: readonly string[]) {
  res.statusCode = 200
  res.setHeader('Content-Type', 'application/x-ndjson; charset=utf-8')
  res.setHeader('Cache-Control', 'no-store')
  for (const l of lines) res.write(l + '\n')
  res.end()
}

function send(res: ServerResponse, status: number, body: unknown) {
  res.statusCode = status
  res.setHeader('Content-Type', 'application/json; charset=utf-8')
  res.setHeader('Cache-Control', 'no-store')
  res.end(JSON.stringify(body))
}

export function simLogsPlugin(dataRoot: string): Plugin {
  loadNames(`${dataRoot}/schema`)
  // 마지막 실행 하나만 기억한다. 같은 폴더에 다시 생성하면(파일 크기 · 수정 시각이 바뀌면) 다시 읽는다
  let cache: { run: string; sig: string; lines: string[] } | null = null
  return {
    name: 'oht-dev-sim-logs',
    apply: 'serve',
    configureServer(server) {
      server.middlewares.use('/__dev/sim-runs', (_req: IncomingMessage, res: ServerResponse) => {
        try {
          send(res, 200, listRuns(dataRoot))
        } catch {
          send(res, 500, { error: 'LIST_FAILED', message: 'data 폴더를 읽을 수 없습니다' })
        }
      })
      server.middlewares.use('/__dev/sim-events', (req: IncomingMessage, res: ServerResponse) => {
        const run = new URL(req.url ?? '', 'http://dev').searchParams.get('run') ?? ''
        let dir: string
        try {
          dir = resolveRun(dataRoot, run)
        } catch {
          send(res, 400, { error: 'BAD_RUN', message: 'run은 data 폴더 안 경로여야 합니다' })
          return
        }
        if (!listRuns(dataRoot).some((r) => r.run === run)) {
          send(res, 404, { error: 'RUN_NOT_FOUND', message: '시뮬레이터 실행 폴더가 없습니다' })
          return
        }
        const sig = runSignature(dir)
        if (cache?.run === run && cache.sig === sig) {
          sendLines(res, cache.lines)
          return
        }
        readRun(dir)
          .then(({ events, stats }) => {
            const lines = [JSON.stringify({ run, stats })]
            for (let i = 0; i < events.length; i += BATCH) lines.push(JSON.stringify(events.slice(i, i + BATCH)))
            cache = { run, sig, lines }
            sendLines(res, lines)
          })
          .catch(() => send(res, 500, { error: 'READ_FAILED', message: '로그를 읽지 못했습니다' }))
      })
    },
  }
}
