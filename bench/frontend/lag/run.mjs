// DSH-529 화면 렉 전후 측정. 빌드한 frontend/dist 를 이 스크립트가 직접 내주고(정적 서버),
// /api 응답은 페이지 안 fetch 대체로 합성 데이터를 준다(로그 원문 · 시뮬레이터 출력 없음 — 대외비 §0).
// Chrome 헤드리스를 DevTools 프로토콜로 조작해 세 장면을 잰다.
//
//   S1 로그 조회: 검색 → 메시지 검색어 10글자 입력(100행) → '더 보기'로 1,000 · 2,000행 → 다시 10글자씩 입력
//   S2 전체 관제: 장비 5,000대 상태 표를 띄워 둔 채 20초(5초 주기 4번) 메인 스레드 시간 → 기기 검색 8글자 입력
//   S3 기기 상세: 첫 장비 상세를 열어 둔 채 20초(로그 표 5초 자동 갱신 4번) 메인 스레드 시간
//
//   cd frontend && npm run build
//   node bench/frontend/lag/run.mjs --dist frontend/dist --label before --out bench/frontend/lag/results/before.json
//
//   S1T(진단): 2,000행에서 10글자 입력을 추적해 스크립트 · 스타일 · 레이아웃 · 페인트 시간으로 나눈다
//   UI(동작 확인): 정렬 · 더 보기 · 입력 · 상세 창 · 장비 링크 · 기기 로그 자동 갱신 · 사이드바 표시 · 기기 표 정렬
//   TOUR(DSH-531 3D 견학): 합성 레일 맵 + 합성 map3d(높이 · 장비 상자) · 가짜 차량으로 처음 자리 · 걷기 · 날기(12 m · 60 m) 프레임 간격 · 메인 스레드
//     빌드: cd frontend && NODE_ENV=development VITE_LIVE_MOCK=1 VITE_LIVE_MOCK_VEHICLES=5000 npx vite build --mode development --outDir <폴더>
//
// 옵션: --rounds 3(반복) · --cpu 4(CPU 느리게 배율) · --scenes S1,S2,S3(기본) — 진단 · 동작 확인은 --scenes S1T,UI --rounds 1. Node 22 이상(내장 fetch · WebSocket). Chrome 경로는 CHROME 환경변수.
// 지표: 입력은 Event Timing(키 입력 → 다음 화면, 16 ms 미만은 기록되지 않아 16으로 센다), 더 보기는 클릭 → 표에 행이 붙은 프레임까지,
//       S2 · S3은 Chrome 추적의 렌더러 메인 스레드 RunTask 합(바쁜 시간) · 가장 긴 작업 · 50 ms 넘는 작업 수.

import { spawn } from 'node:child_process'
import { createServer } from 'node:http'
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, extname, join, relative, resolve } from 'node:path'

const args = Object.fromEntries(
  process.argv.slice(2).reduce((acc, a, i, all) => (a.startsWith('--') ? [...acc, [a.slice(2), all[i + 1]]] : acc), []),
)
const dist = resolve(args.dist ?? 'frontend/dist')
const label = args.label ?? 'run'
const out = args.out ?? null
const rounds = Number(args.rounds ?? 3)
const cpu = Number(args.cpu ?? 4)
const scenes = (args.scenes ?? 'S1,S2,S3').split(',')
// 3D 지도(WebGL)는 GPU 없는 헤드리스에서 소프트웨어 렌더러를 명시해야 뜬다(S4)
const webgl = scenes.includes('S4') || scenes.includes('SHOT') || scenes.includes('VIEW') || scenes.includes('TOUR') || scenes.includes('TOURVIEW')
// DSH-530: --gpu 1 이면 소프트웨어 렌더러 대신 이 PC의 GPU(ANGLE D3D11)로 그린다 — 소프트웨어 렌더러는 GPU 쪽이 막혀 초당 3프레임에서 멈춘다
const gpu = args.gpu === '1'
const chrome = process.env.CHROME ?? 'C:/Program Files/Google/Chrome/Application/chrome.exe'
const sleep = (ms) => new Promise((r) => setTimeout(r, ms))
if (!existsSync(join(dist, 'index.html'))) throw new Error(`빌드 결과가 없습니다: ${dist} (cd frontend && npm run build)`)

// ---------- 정적 서버(빌드 결과만) ----------
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.css': 'text/css', '.svg': 'image/svg+xml', '.png': 'image/png', '.json': 'application/json', '.woff2': 'font/woff2' }
const server = createServer((req, res) => {
  const path = decodeURIComponent(new URL(req.url, 'http://x').pathname)
  if (path.startsWith('/api/')) {
    // 페이지 안 fetch 대체가 받지 못한 요청(EventSource 등)
    res.writeHead(404, { 'content-type': 'application/json' })
    return res.end('{"error":"BENCH_NOT_FOUND","message":"bench"}')
  }
  let file = join(dist, path === '/' ? 'index.html' : path)
  if (!file.startsWith(dist) || !existsSync(file) || statSync(file).isDirectory()) file = join(dist, 'index.html')
  res.writeHead(200, { 'content-type': MIME[extname(file)] ?? 'application/octet-stream' })
  res.end(readFileSync(file))
})
await new Promise((r) => server.listen(0, '127.0.0.1', r))
const base = `http://127.0.0.1:${server.address().port}`

// ---------- 페이지 안에 먼저 심는 것: 합성 API + 관측기 ----------
function pageShim(opts) {
  const lag = (window.__lag = { long: [], events: [], calls: {} })
  try {
    new PerformanceObserver((l) => { for (const e of l.getEntries()) lag.long.push({ start: e.startTime, dur: e.duration }) }).observe({ type: 'longtask', buffered: true })
    new PerformanceObserver((l) => { for (const e of l.getEntries()) lag.events.push({ name: e.name, start: e.startTime, dur: e.duration, id: e.interactionId }) }).observe({ type: 'event', durationThreshold: 16, buffered: true })
  } catch { /* 관측기를 못 쓰는 브라우저 */ }

  const PAGES = 40 // 검색 최대 4,000행
  const N_DEV = 5000
  const T0 = Date.now()
  const BASE = Date.parse('2030-01-01T12:00:00Z')
  const LEVELS = ['INFO', 'INFO', 'INFO', 'WARN', 'ERROR', 'DEBUG']
  const pad = (n) => String(n).padStart(4, '0')
  const iso = (ms) => new Date(ms).toISOString().replace(/\.\d{3}Z$/, 'Z')
  // DSH-530: 가짜 실시간 차량(devLiveSource, OHT-0001 …)과 같은 ID — 지도 색이 장비 상태(관제 상태)를 따라가게
  const dev = (n) => `OHT-${pad(n)}`
  // i: 0이 가장 최근. 음수는 측정 중에 새로 들어온 줄(자동 갱신 장면)
  function row(device, i) {
    const level = LEVELS[((i % 6) + 6) % 6]
    const t = BASE - i * 1000
    const k = ((i % 40) + 40) % 40
    return {
      device_id: device, source: `${device}/DemoLogger/DEMO/20300101_12_DEMO.jsonl`, offset: 1_000_000 - i * 97,
      event_time: iso(t), collected_at: iso(t + 2000), received_at: iso(t + 2500), stored_at: iso(t + 3000),
      logger: 'DEMO', level, grp: 'DEMO', type: `DEMO/EVENT_${k}`, method: `DemoMethod${k % 7}`,
      result: k % 9 === 0 ? 'fail' : 'ok', is_error: level === 'ERROR' || k % 9 === 0 ? 1 : 0,
      err_text: null, reason: null, carrier_id: null, port_id: null, node: k * 3, alarm_code: null, alarm_name: null,
      search_text: `합성 메시지 ${i} 상태 ${((i * 7919) % 1000 + 1000) % 1000} 구간 ${k} DemoMethod${k % 7} 벤치 전용 문자열`,
      parse_status: 'VALID', parse_error: '', event_time_source: 'raw', log_family: 'Demo', log_type: 'DEMO',
      noise_class: 'none', storage_status: 'stored',
    }
  }
  function search(body) {
    const limit = body.limit ?? 100
    const one = Array.isArray(body.device_ids) && body.device_ids.length === 1 ? body.device_ids[0] : null
    // 장비 하나 · 첫 쪽(기기 상세 로그 표): 5초마다 새 줄 하나가 맨 위에 붙는다 — 나머지는 같은 줄(같은 identity)
    const shift = one && !body.cursor ? Math.floor((Date.now() - T0) / 5000) : 0
    const start = body.cursor ? (1_000_000 - body.cursor.offset) / 97 + 1 : -shift
    const rows = []
    for (let i = start; i < start + limit && i < PAGES * 100; i++) rows.push(row(one ?? dev(1 + (((i % 50) + 50) % 50)), i))
    const last = rows[rows.length - 1]
    const more = last && start + limit < PAGES * 100
    return { rows, next_cursor: more ? { event_time: last.event_time, device_id: last.device_id, source: last.source, offset: last.offset } : null }
  }
  const thresholds = { silentMs: 10_000, storeLagHoldMs: 60_000, errorWindowMs: 900_000, storeWindowMs: 300_000, alarmWindowMs: 600_000, repeatAlarms: 3, readyIdleAfterMs: 600_000, activeWindowMs: 3_600_000 }
  const devices = []
  for (let n = 1; n <= N_DEV; n++) {
    // 이상 기기는 두지 않는다: 있으면 전체 관제가 들어가자마자 이상 기기 상세를 돌려 보여 줘 기기 표가 사라진다(S2는 표를 잰다)
    const bad = false
    devices.push({
      deviceId: dev(n), status: n % 211 === 0 ? 'silent' : 'receiving', lastReceivedAt: iso(T0 - (n % 9) * 1000), lastEventAt: iso(T0 - (n % 9) * 1000 - 500),
      lastStoredAt: iso(T0 - (n % 9) * 1000 - 3000), recentErrors: n % 5, lastLevel: LEVELS[n % 6],
      health: bad ? 'abnormal' : 'normal', healthReason: bad ? 'error-rate' : 'ready', mainState: bad ? 'STOP' : 'DRIVING', sectionWait: n % 13 === 0 && !bad,
    })
  }
  const counts = { total: N_DEV, receiving: devices.filter((d) => d.status === 'receiving').length, silent: devices.filter((d) => d.status === 'silent').length, error: 0, unknown: 0, hold: 0 }
  const health = { abnormal: devices.filter((d) => d.health === 'abnormal').length, caution: 0, idle: 0, normal: devices.filter((d) => d.health === 'normal').length }
  const summary = { asOf: iso(T0), receiptSource: 'live', liveFallback: false, judgement: 'ok', storeDelayed: false, storeLagMs: 0, counts, health, sectionWait: devices.filter((d) => d.sectionWait).length, thresholds }
  // 장비 목록 본문은 한 번만 만든다(매 주기 직렬화 비용이 측정에 섞이지 않게). 화면의 JSON 해석은 매번 일어난다.
  const devicesBody = JSON.stringify({ ...summary, storeWatermark: iso(T0), devices })
  const summaryBody = JSON.stringify(summary)

  // 합성 레일 맵(S4): 줄 40개 × 노드 100개, 줄마다 한 바퀴 도는 고리. 실제 맵(대외비)은 쓰지 않는다
  const ROWS_N = 40
  const COLS_N = 100
  const mapNodes = []
  const mapLinks = []
  const mapBays = []
  for (let r = 0; r < ROWS_N; r++) {
    for (let c = 0; c < COLS_N; c++) mapNodes.push({ id: r * COLS_N + c + 1, name: `N${r}-${c}`, x: c * 2000, y: r * 3000, zcu: null, zcuRole: 'none' })
    for (let c = 0; c < COLS_N; c++) {
      const from = r * COLS_N + c + 1
      const to = r * COLS_N + ((c + 1) % COLS_N) + 1
      mapLinks.push({ id: mapLinks.length + 1, name: `L${mapLinks.length + 1}`, from, to, bay: `B${r}`, length: c === COLS_N - 1 ? (COLS_N - 1) * 2000 : 2000, curve: false })
    }
    mapBays.push({ id: `B${r}`, kind: 'intrabay', neighbors: [], bounds: { minX: 0, minY: r * 3000 - 500, maxX: (COLS_N - 1) * 2000, maxY: r * 3000 + 500 } })
  }
  const mapBody = JSON.stringify({
    schemaVersion: 1, unit: 'mm',
    source: { format: 'bench', converter: 'bench@1', fileName: 'bench.xlsx', fileBytes: 1, modifiedAt: '2030-01-01T00:00:00Z', sha256: '0', loadedAt: '2030-01-01T00:00:00Z' },
    bounds: { minX: 0, minY: 0, maxX: (COLS_N - 1) * 2000, maxY: (ROWS_N - 1) * 3000 },
    idRules: { node: 'bench', link: 'bench' },
    nodes: mapNodes, links: mapLinks, bays: mapBays, equipment: [], ports: [], zcus: [], vehicleTypes: [], assumptions: [], warnings: [],
  })

  // DSH-531 합성 map3d: 같은 격자에 높이(줄마다 3.6 · 4.0 m 번갈아)와 장비 상자(줄 사이, 노드 2개마다) · 로드포트. 곡선 점은 없다(직선)
  const rowZ = (r) => (r % 2 ? 4000 : 3600)
  const map3dBody = JSON.stringify({
    schemaVersion: 1, kind: 'map3d', unit: 'mm',
    source: { railMap: { sha256: '0' } },
    bounds: { minX: 0, minY: 0, maxX: (COLS_N - 1) * 2000, maxY: (ROWS_N - 1) * 3000 },
    assumptions: ['합성 맵(측정용)'],
    nodes: mapNodes.map((n) => ({ id: n.id, x: n.x, y: n.y, z: rowZ(Math.floor((n.id - 1) / COLS_N)) })),
    links: mapLinks.map((l) => { const z = rowZ(Math.floor((l.from - 1) / COLS_N)); return { id: l.id, from: l.from, to: l.to, bay: l.bay, length: l.length, curve: false, z: [z, z] } }),
    equipment: mapNodes.filter((n) => n.id % 2 === 0).map((n) => ({ id: `E${n.id}`, toolGroup: `G${n.id % 7}`, x: n.x, y: n.y + 1500, width: 1200, depth: 900, height: 1800 + (n.id % 9) * 100 })),
    ports: mapNodes.filter((n) => n.id % 2 === 0).map((n) => ({ id: `P${n.id}`, equipment: `E${n.id}`, link: null, x: n.x, y: n.y + 900, z: 900 })),
  })

  const realFetch = window.fetch.bind(window)
  const json = (body, status = 200) => new Response(body, { status, headers: { 'content-type': 'application/json' } })
  window.fetch = async (input, init) => {
    const url = new URL(typeof input === 'string' ? input : input.url, location.href)
    if (!url.pathname.startsWith('/api/')) return realFetch(input, init)
    const p = url.pathname
    lag.calls[p] = (lag.calls[p] ?? 0) + 1
    await new Promise((r) => setTimeout(r, 30)) // 네트워크 흉내
    if (p === '/api/v1/logs/search' || p === '/api/v1/logs/failures/search') return json(JSON.stringify(search(JSON.parse(init?.body ?? '{}'))))
    if (p === '/api/v1/devices') return json(devicesBody)
    if (p === '/api/v1/devices/summary') return json(summaryBody)
    // 레일 맵은 지도 장면(S4)에서만 준다 — S1~S3은 지도 없이(처음 측정과 같은 조건)
    if (p === '/api/v1/map' && opts.map) return json(mapBody)
    if (p === '/api/v1/map3d' && opts.map) return json(map3dBody)
    return json('{"error":"BENCH_NOT_FOUND","message":"bench"}', 404)
  }
}

// ---------- Chrome · DevTools 프로토콜 ----------
const port = 9300 + Math.floor(Math.random() * 400)
const profile = mkdtempSync(join(tmpdir(), 'dsh529-lag-'))
// DSH-530 VIEW 장면은 창을 띄워 사람이 직접 본다(헤드리스 아님)
const view = scenes.includes('VIEW') || scenes.includes('TOURVIEW')
const proc = spawn(chrome, [...(view ? [] : ['--headless=new', '--hide-scrollbars']), `--remote-debugging-port=${port}`, `--user-data-dir=${profile}`, '--window-size=1440,1000', '--lang=ko-KR', '--no-first-run', '--no-default-browser-check', ...(webgl ? (gpu ? ['--use-angle=d3d11', '--ignore-gpu-blocklist', '--enable-gpu-rasterization'] : ['--enable-unsafe-swiftshader', '--use-angle=swiftshader']) : []), 'about:blank'], { stdio: 'ignore' })
let targets = null
for (let i = 0; i < 75 && !targets; i++) {
  await sleep(200)
  try { targets = await (await fetch(`http://127.0.0.1:${port}/json/list`)).json() } catch { /* 아직 */ }
}
if (!targets) throw new Error('Chrome DevTools 에 붙지 못했습니다')
const version = await (await fetch(`http://127.0.0.1:${port}/json/version`)).json()
const ws = new WebSocket(targets.find((t) => t.type === 'page').webSocketDebuggerUrl)
await new Promise((r, j) => { ws.onopen = r; ws.onerror = j })
let seq = 0
const pending = new Map()
const listeners = new Map()
ws.onmessage = (e) => {
  const m = JSON.parse(e.data)
  if (m.id && pending.has(m.id)) { pending.get(m.id)(m); pending.delete(m.id) }
  else if (m.method) for (const fn of listeners.get(m.method) ?? []) fn(m.params)
}
const on = (method, fn) => listeners.set(method, [...(listeners.get(method) ?? []), fn])
const off = (method) => listeners.delete(method)
const send = (method, params = {}) => new Promise((r, j) => {
  const id = ++seq
  pending.set(id, (m) => (m.error ? j(new Error(`${method}: ${m.error.message}`)) : r(m.result)))
  ws.send(JSON.stringify({ id, method, params }))
})
const evaluate = async (expr, awaitPromise = false) => {
  const r = await send('Runtime.evaluate', { expression: expr, returnByValue: true, awaitPromise })
  if (r.exceptionDetails) throw new Error(r.exceptionDetails.exception?.description ?? r.exceptionDetails.text)
  return r.result.value
}
async function waitFor(expr, ms = 15_000) {
  const end = Date.now() + ms
  while (Date.now() < end) {
    if (await evaluate(expr)) return
    await sleep(100)
  }
  throw new Error(`기다림 초과: ${expr}`)
}
async function open(hash) {
  // 장면마다 새 문서로(같은 주소에 # 만 바꾸면 페이지가 다시 뜨지 않고 앞 장면 상태가 남는다)
  await send('Page.navigate', { url: 'about:blank' })
  await waitFor('location.href === "about:blank" && document.readyState === "complete"')
  await send('Page.navigate', { url: `${base}/${hash}` })
  await waitFor('document.readyState === "complete" && !!document.querySelector(".app-shell, #root > *")')
}
const now = () => evaluate('performance.now()')

/** 키 하나씩 실제 키 이벤트로. 끝나면 그 사이 입력(interaction)별 가장 긴 Event Timing 시간 */
async function typeText(selector, text, gapMs = 120) {
  await evaluate(`(() => { const el = document.querySelector(${JSON.stringify(selector)}); el.focus(); el.setSelectionRange?.(el.value.length, el.value.length); return true })()`)
  const t0 = await now()
  for (const ch of text) {
    await send('Input.dispatchKeyEvent', { type: 'keyDown', key: ch, text: ch, unmodifiedText: ch })
    await send('Input.dispatchKeyEvent', { type: 'keyUp', key: ch })
    await sleep(gapMs)
  }
  await sleep(600)
  const evs = await evaluate(`window.__lag.events.filter((e) => e.start >= ${t0} && e.id > 0)`)
  const byId = new Map()
  for (const e of evs) byId.set(e.id, Math.max(byId.get(e.id) ?? 0, e.dur))
  const per = [...byId.values()]
  while (per.length < text.length) per.push(16) // 16 ms 미만은 기록되지 않는다
  return stat(per)
}

/** Chrome 추적: 렌더러 메인 스레드의 최상위 작업(RunTask) */
const traceFor = (ms) => traceDuring(() => sleep(ms), ms)

/** 메인 스레드 이벤트 이름별 합(서로 겹칠 수 있음 — 스크립트 안에서 강제 레이아웃이 일어나면 둘 다에 들어간다) */
const BREAKDOWN = ['EventDispatch', 'FunctionCall', 'TimerFire', 'FireAnimationFrame', 'v8.run', 'UpdateLayoutTree', 'Layout', 'PrePaint', 'Paint', 'Layerize', 'Commit', 'HitTest']

async function traceDuring(fn, windowMs = null) {
  const chunks = []
  on('Tracing.dataCollected', (p) => chunks.push(...p.value))
  const done = new Promise((r) => on('Tracing.tracingComplete', r))
  await send('Tracing.start', { transferMode: 'ReportEvents', traceConfig: { includedCategories: ['toplevel', 'devtools.timeline', 'disabled-by-default-devtools.timeline'] } })
  const lt0 = await now()
  const calls0 = await evaluate('({ ...window.__lag.calls })')
  const value = await fn()
  await send('Tracing.end')
  await done
  off('Tracing.dataCollected'); off('Tracing.tracingComplete')
  const mains = new Set(chunks.filter((e) => e.ph === 'M' && e.name === 'thread_name' && e.args?.name === 'CrRendererMain').map((e) => `${e.pid}:${e.tid}`))
  const per = new Map()
  for (const e of chunks) {
    if (e.ph !== 'X' || e.name !== 'RunTask' || !mains.has(`${e.pid}:${e.tid}`)) continue
    const k = `${e.pid}:${e.tid}`
    per.set(k, [...(per.get(k) ?? []), e.dur / 1000])
  }
  // 페이지 스레드 = 가장 바쁜 렌더러 메인
  const pageThread = [...per.entries()].sort((a, b) => b[1].reduce((s, x) => s + x, 0) - a[1].reduce((s, x) => s + x, 0))[0]
  const tasks = pageThread?.[1] ?? []
  const byName = {}
  for (const e of chunks) {
    if (e.ph !== 'X' || !pageThread || `${e.pid}:${e.tid}` !== pageThread[0] || !BREAKDOWN.includes(e.name)) continue
    byName[e.name] = round((byName[e.name] ?? 0) + e.dur / 1000)
  }
  const long = await evaluate(`window.__lag.long.filter((e) => e.start >= ${lt0}).map((e) => e.dur)`)
  const calls1 = await evaluate('({ ...window.__lag.calls })')
  const apiCalls = Object.fromEntries(Object.entries(calls1).map(([k, v]) => [k, v - (calls0[k] ?? 0)]).filter(([, v]) => v > 0))
  return {
    value,
    byName,
    apiCalls,
    windowMs,
    busyMs: round(tasks.reduce((s, x) => s + x, 0)),
    maxTaskMs: round(Math.max(0, ...tasks)),
    tasksOver50: tasks.filter((x) => x > 50).length,
    longtasks: long.length,
    longestLongtaskMs: round(Math.max(0, ...long)),
  }
}

/** 결과 표가 가진 행 수(가상화되면 DOM 에는 일부만 있으므로 aria-rowcount — 없으면 옛 빌드라 tbody 행을 센다) */
const ROWS = `(() => { const t = document.querySelector('.lx-table'); if (!t) return 0; const c = t.getAttribute('aria-rowcount'); return c ? Number(c) - 1 : t.querySelectorAll('tbody tr').length })()`

/** '더 보기' 한 번: 클릭 → 표의 행이 want 개가 된 프레임까지 */
async function loadMore(want) {
  return evaluate(`new Promise((res, rej) => {
    const btn = document.querySelector('.lx-more-btn'); if (!btn) return rej(new Error('더 보기 버튼 없음'))
    const t0 = performance.now(); btn.click()
    const end = t0 + 20000
    const tick = () => { const n = ${ROWS}
      if (n >= ${want}) res(performance.now() - t0); else if (performance.now() > end) rej(new Error('행이 늘지 않음 ' + n)); else requestAnimationFrame(tick) }
    requestAnimationFrame(tick) })`, true)
}

const round = (x) => Math.round(x * 10) / 10
function stat(xs) {
  const s = [...xs].sort((a, b) => a - b)
  const q = (p) => s[Math.min(s.length - 1, Math.floor(p * (s.length - 1) + 0.5))]
  return { n: s.length, median: round(q(0.5)), p90: round(q(0.9)), max: round(s[s.length - 1]), mean: round(s.reduce((a, b) => a + b, 0) / s.length), all: s.map(round) }
}

// ---------- 장면 ----------
async function sceneS1() {
  await open('#/logs')
  await waitFor('!!document.querySelector(".lx-search-form button[type=submit]")')
  await evaluate('document.querySelector(".lx-search-form button[type=submit]").click()')
  await waitFor(`${ROWS} >= 100`)
  await sleep(500)
  const r = { typing: {}, loadMore: [] }
  r.typing.rows100 = await typeText('.lx-text input', 'abcdefghij')
  for (let n = 200; n <= 2000; n += 100) {
    r.loadMore.push({ rows: n, ms: round(await loadMore(n)) })
    await sleep(250)
    if (n === 1000) r.typing.rows1000 = await typeText('.lx-text input', 'klmnopqrst')
  }
  r.typing.rows2000 = await typeText('.lx-text input', 'uvwxyzabcd')
  r.loadMoreLast5 = stat(r.loadMore.slice(-5).map((x) => x.ms))
  return r
}

async function sceneS2() {
  await open('#/overview')
  await waitFor('document.querySelectorAll(".device-table .dt-device").length >= 50', 20_000)
  await sleep(2000)
  const r = {}
  r.idle20s = await traceFor(20_500)
  r.idle20s.tableRows = await evaluate('document.querySelectorAll(".device-table .dt-device").length')
  r.typingSearch = await typeText('input[placeholder^="기기 검색"]', 'DEMO-001')
  return r
}

async function sceneS3() {
  await open('#/overview')
  await waitFor('document.querySelectorAll(".device-table .dt-device").length >= 50', 20_000)
  await evaluate('document.querySelector(".device-table .dt-device").click()')
  await waitFor('document.querySelectorAll(".device-logs .lx-table tbody tr").length >= 100', 20_000)
  await sleep(1000)
  const detail20s = await traceFor(20_500)
  detail20s.logRows = await evaluate('document.querySelectorAll(".device-logs .lx-table tbody tr").length')
  return { detail20s }
}

/** 로그 조회 2,000행에서 검색어 10글자 입력을 추적해 스크립트 · 스타일 · 레이아웃 · 페인트로 나눠 본다(진단용) */
async function sceneS1T() {
  await open('#/logs')
  await waitFor('!!document.querySelector(".lx-search-form button[type=submit]")')
  await evaluate('document.querySelector(".lx-search-form button[type=submit]").click()')
  await waitFor(`${ROWS} >= 100`)
  for (let n = 200; n <= 2000; n += 100) await loadMore(n)
  await sleep(500)
  const t = await traceDuring(() => typeText('.lx-text input', 'abcdefghij'))
  return { typing2000: t.value, trace: { ...t, value: undefined } }
}

/** 화면 동작이 그대로인지(정렬 · 더 보기 · 입력 · 상세 창 · 장비 링크 · 기기 로그 자동 갱신 · 사이드바) */
async function sceneUI() {
  const checks = []
  const ok = (name, cond, detail = '') => checks.push({ name, ok: !!cond, detail: String(detail) })
  const firstCell = (scope) => evaluate(`document.querySelector(${JSON.stringify(scope + ' tbody tr td')})?.textContent ?? ''`)
  const rows = (scope) => evaluate(`document.querySelectorAll(${JSON.stringify(scope + ' tbody tr')}).length`)
  const setSort = (v) => evaluate(`(() => { const s = document.querySelector('.lx-group-tools select')
    Object.getOwnPropertyDescriptor(HTMLSelectElement.prototype, 'value').set.call(s, ${JSON.stringify(v)})
    s.dispatchEvent(new Event('change', { bubbles: true })); return true })()`)

  await open('#/logs')
  await waitFor('!!document.querySelector(".lx-search-form button[type=submit]")')
  await evaluate('document.querySelector(".lx-search-form button[type=submit]").click()')
  await waitFor(`${ROWS} >= 100`)
  const newest = await firstCell('.lx-table')
  await setSort('oldest'); await sleep(300)
  const oldest = await firstCell('.lx-table')
  ok('정렬 오래된 순 → 첫 줄 바뀜', oldest !== newest, `${newest} → ${oldest}`)
  await setSort('newest'); await sleep(300)
  ok('정렬 최신순으로 되돌림', (await firstCell('.lx-table')) === newest)
  await loadMore(200)
  ok('더 보기 → 200행', (await rows('.lx-table')) === 200)
  await typeText('.lx-text input', 'abc', 60)
  ok('검색어 입력 뒤에도 표 그대로(200행 · 첫 줄 같음)', (await rows('.lx-table')) === 200 && (await firstCell('.lx-table')) === newest)
  await evaluate('document.querySelectorAll(".lx-table tbody tr")[3].click()')
  await waitFor('!!document.querySelector(".log-modal")')
  ok('줄 누르면 상세 창', true)
  for (const type of ['keyDown', 'keyUp']) await send('Input.dispatchKeyEvent', { type, key: 'Escape', code: 'Escape', windowsVirtualKeyCode: 27 })
  await sleep(300)
  ok('Esc 로 상세 창 닫힘', !(await evaluate('!!document.querySelector(".log-modal")')))
  const dev = await evaluate('document.querySelector(".lx-device-link").textContent')
  await evaluate('document.querySelector(".lx-device-link").click()')
  await waitFor('location.hash.startsWith("#/overview/")')
  ok('장비 링크 → 그 기기 상세', (await evaluate('location.hash')) === `#/overview/${dev}`, dev)
  await waitFor('document.querySelectorAll(".device-logs .lx-table tbody tr").length >= 100', 20_000)
  const top0 = await firstCell('.device-logs .lx-table')
  let top1 = top0
  for (let i = 0; i < 24 && top1 === top0; i++) { await sleep(500); top1 = await firstCell('.device-logs .lx-table') }
  ok('기기 로그 5초 자동 갱신 → 새 줄이 맨 위', top1 !== top0, `${top0} → ${top1}`)
  ok('기기 로그 자동 갱신 뒤 100행 유지', (await rows('.device-logs .lx-table')) === 100)
  await open('#/overview')
  await waitFor('document.querySelectorAll(".device-table .dt-device").length >= 50', 20_000)
  await sleep(5500)
  ok('사이드바 조회 API 표시(주기 조회 응답)', (await evaluate('document.querySelector(".system-status-text")?.textContent ?? ""')).includes('응답 정상'))
  await evaluate('[...document.querySelectorAll(".device-table .dt-sort")].find((b) => b.textContent.startsWith("기기")).click()')
  await sleep(300)
  ok('기기 표 기기 순 정렬 → DEMO-0001 먼저', (await evaluate('document.querySelector(".device-table .dt-device").textContent')) === 'DEMO-0001')

  // 가상화(DSH-529, 200행 넘으면): 1,000행 불러온 뒤 DOM 행 수 · 맨 아래 · 맨 위 · 상세 창. 옛 빌드는 가상화가 없어 '해당 없음'으로 적는다
  await open('#/logs')
  await waitFor('!!document.querySelector(".lx-search-form button[type=submit]")')
  await evaluate('document.querySelector(".lx-search-form button[type=submit]").click()')
  await waitFor(`${ROWS} >= 100`)
  for (let n = 200; n <= 1000; n += 100) await loadMore(n)
  await sleep(400)
  const domRows = await evaluate('document.querySelectorAll(".lx-table tbody tr[data-k]").length')
  const virtual = domRows > 0
  ok('표 전체 행 수 1,000(aria-rowcount 또는 실제 행)', (await evaluate(ROWS)) === 1000)
  if (virtual) {
    ok('가상화: DOM 에는 일부 행만', domRows < 300, domRows)
    const firstTime = await firstCell('.lx-table')
    await evaluate('window.scrollTo(0, document.documentElement.scrollHeight)')
    await sleep(600)
    const lastIdx = await evaluate('Math.max(...[...document.querySelectorAll(".lx-table tbody tr[data-k]")].map((tr) => Number(tr.getAttribute("aria-rowindex"))))')
    ok('가상화: 맨 아래로 스크롤하면 마지막 줄(aria-rowindex 1001)이 그려짐', lastIdx === 1001, lastIdx)
    const shownBottom = await evaluate('(() => { const tr = [...document.querySelectorAll(".lx-table tbody tr[data-k]")].find((x) => x.getAttribute("aria-rowindex") === "1001"); if (!tr) return false; const r = tr.getBoundingClientRect(); return r.bottom > 0 && r.top < innerHeight })()')
    ok('가상화: 마지막 줄이 화면 안에 보임', shownBottom)
    await evaluate('[...document.querySelectorAll(".lx-table tbody tr[data-k]")].at(-1).click()')
    await waitFor('!!document.querySelector(".log-modal")')
    ok('가상화: 아래쪽 줄 누르면 상세 창', true)
    for (const type of ['keyDown', 'keyUp']) await send('Input.dispatchKeyEvent', { type, key: 'Escape', code: 'Escape', windowsVirtualKeyCode: 27 })
    await sleep(200)
    await evaluate('window.scrollTo(0, 0)')
    await sleep(600)
    ok('가상화: 맨 위로 돌아오면 첫 줄 그대로', (await firstCell('.lx-table')) === firstTime, firstTime)
  } else ok('가상화: 해당 없음(이 빌드는 가상화 없음)', true, `DOM ${await evaluate('document.querySelectorAll(".lx-table tbody tr").length')}행`)
  return { passed: checks.every((c) => c.ok), checks }
}

/** S4 지도: 장비 5,000대 · 개발용 가짜 실시간 차량(VITE_LIVE_MOCK=1, 대수 VITE_LIVE_MOCK_VEHICLES)으로 띄운 빌드가 필요하다 */
async function sceneS4() {
  await open('#/overview')
  await waitFor('!!window.__liveMock && document.querySelectorAll(".device-table .dt-device").length >= 50 && !!document.querySelector(".overview-rail-map canvas")', 40_000)
  await sleep(5000)
  const mapWindow = async (ms = 10_000) => {
    await evaluate('(() => { if (window.__mapPerf) window.__mapPerf.samples = {}; return true })()')
    const t = await traceDuring(() => evaluate(`new Promise((res) => { let n = 0, worst = 0, last = performance.now(); const gaps = []; const end = last + ${ms}
      const f = (t) => { gaps.push(t - last); worst = Math.max(worst, t - last); last = t; n++; if (t < end) requestAnimationFrame(f)
        else { gaps.sort((a, b) => a - b); res({ rafPerSec: n / ${ms / 1000}, p95FrameMs: gaps[Math.floor(gaps.length * 0.95)], worstFrameMs: worst }) } }
      requestAnimationFrame(f) })`, true))
    const draws = await evaluate(`(() => { const out = {}; for (const [k, v] of Object.entries(window.__mapPerf?.samples ?? {})) out[k] = { perSec: Math.round(v.length / ${ms / 1000} * 10) / 10, meanMs: Math.round(v.reduce((a, b) => a + b, 0) / Math.max(1, v.length) * 100) / 100 }; return out })()`)
    const mapOnScreen = await evaluate('(() => { const r = document.querySelector(".overview-rail-map")?.getBoundingClientRect(); return !!r && r.bottom > 0 && r.top < innerHeight })()')
    return { ...t.value, busyMsPerSec: round(t.busyMs / (ms / 1000)), maxTaskMs: t.maxTaskMs, tasksOver50: t.tasksOver50, byName: t.byName, draws, mapOnScreen, vehicles: await evaluate('window.__liveMock?.server?.vehicleIds?.length ?? null') }
  }
  const r = {}
  r.map3d = await mapWindow()
  await evaluate('[...document.querySelectorAll("button")].find((b) => b.textContent.trim() === "2D").click()')
  await waitFor('!!document.querySelector(".overview-rail-map canvas")', 20_000)
  await sleep(4000)
  r.map2d = await mapWindow()
  await evaluate('document.querySelector(".device-card").scrollIntoView({ block: "start" })')
  await sleep(1500)
  r.scrolledToTable = await mapWindow()
  return r
}

/**
 * DSH-530 SHOT 눈 확인: 가짜 차량(VITE_LIVE_MOCK_VEHICLES)으로 띄운 전체 관제 지도를 2D 전체 · 2D 확대 · 3D 로 찍어 --shots 폴더에 PNG 로 둔다.
 * 합성 레일 맵(실제 맵 아님)이라 레포 밖에 둬도 되지만 결과 폴더(results)에는 넣지 않는다.
 */
async function sceneSHOT() {
  const dir = resolve(args.shots ?? 'shots')
  mkdirSync(dir, { recursive: true })
  const shot = async (name) => {
    const r = await send('Page.captureScreenshot', { format: 'png' })
    writeFileSync(join(dir, `${name}.png`), Buffer.from(r.data, 'base64'))
  }
  await open('#/overview')
  await waitFor('!!window.__liveMock && !!document.querySelector(".overview-rail-map canvas")', 40_000)
  await sleep(4000)
  await shot('3d')
  await evaluate('[...document.querySelectorAll("button")].find((b) => b.textContent.trim() === "2D").click()')
  await waitFor('!!document.querySelector(".overview-rail-map canvas")', 20_000)
  await sleep(3000)
  await shot('2d-all')
  // 확대 기준점: --zoom-at x,y(화면 px), 없으면 지도 가운데
  const box = args['zoom-at']
    ? Object.fromEntries(['x', 'y'].map((k, i) => [k, Number(args['zoom-at'].split(',')[i])]))
    : JSON.parse(await evaluate('JSON.stringify((() => { const r = document.querySelector(".overview-rail-map").getBoundingClientRect(); return { x: r.left + r.width / 2, y: r.top + r.height / 2 } })())'))
  for (let i = 0; i < 4; i++) {
    await send('Input.dispatchMouseEvent', { type: 'mouseWheel', x: box.x, y: box.y, deltaX: 0, deltaY: -400 })
    await sleep(150)
  }
  await sleep(1500)
  await shot('2d-zoom')
  for (let i = 0; i < 4; i++) {
    await send('Input.dispatchMouseEvent', { type: 'mouseWheel', x: box.x, y: box.y, deltaX: 0, deltaY: -400 })
    await sleep(150)
  }
  await sleep(1500)
  await shot('2d-zoom2')
  return { dir }
}

/** DSH-530 VIEW: 합성 API · 합성 레일 맵 · 가짜 차량 빌드를 창으로 띄워 두고, 사람이 창을 닫을 때까지 기다린다(--gpu 1 권장) */
async function sceneVIEW() {
  await open('#/overview')
  console.log('창이 열렸습니다. 다 보면 Chrome 창을 닫으세요.')
  await new Promise((r) => proc.once('exit', r))
  process.exit(0)
}

/**
 * DSH-531 TOUR 3D 견학: 장비 5,000대 · 가짜 차량(VITE_LIVE_MOCK=1 · VITE_LIVE_MOCK_VEHICLES) 빌드. 네 자세에서 10초씩 프레임 간격 · 메인 스레드 · 차량 배치 시간 · LOD 대수.
 *   walk0(처음 자리, 눈 높이) · walk(W 를 누른 채 걷기) · fly(날기 12 m — 레일 위에서 내려다봄) · high(날기 60 m — 안개가 멀어져 대부분 차량이 보임)
 */
async function sceneTOUR() {
  await open('#/tour')
  try {
    await waitFor('!!window.__liveMock && !!document.querySelector(".tour-canvas") && !!window.__tour', 40_000)
  } catch (e) {
    console.error(await evaluate('JSON.stringify({ live: !!window.__liveMock, canvas: !!document.querySelector(".tour-canvas"), tour: !!window.__tour, calls: window.__lag?.calls, text: document.body.innerText.slice(0, 400) })'))
    throw e
  }
  await sleep(5000)
  const win = async (ms = 10_000) => {
    await evaluate('(() => { if (window.__mapPerf) window.__mapPerf.samples = {}; return true })()')
    const t = await traceDuring(() => evaluate(`new Promise((res) => { let n = 0, worst = 0, last = performance.now(); const gaps = []; const end = last + ${ms}
      const f = (t) => { gaps.push(t - last); worst = Math.max(worst, t - last); last = t; n++; if (t < end) requestAnimationFrame(f)
        else { gaps.sort((a, b) => a - b); res({ rafPerSec: n / ${ms / 1000}, p50FrameMs: gaps[Math.floor(gaps.length * 0.5)], p95FrameMs: gaps[Math.floor(gaps.length * 0.95)], worstFrameMs: worst }) } }
      requestAnimationFrame(f) })`, true))
    const draws = await evaluate(`(() => { const out = {}; for (const [k, v] of Object.entries(window.__mapPerf?.samples ?? {})) { const s = [...v].sort((a, b) => a - b); out[k] = { perSec: Math.round(v.length / ${ms / 1000} * 10) / 10, meanMs: Math.round(v.reduce((a, b) => a + b, 0) / Math.max(1, v.length) * 100) / 100, p95Ms: Math.round((s[Math.floor(s.length * 0.95)] ?? 0) * 100) / 100 } } return out })()`)
    const stats = await evaluate('JSON.stringify(window.__tour.currentStats)')
    return { ...t.value, busyMsPerSec: round(t.busyMs / (ms / 1000)), maxTaskMs: t.maxTaskMs, tasksOver50: t.tasksOver50, byName: t.byName, draws, stats: JSON.parse(stats) }
  }
  const key = (type, code) => send('Input.dispatchKeyEvent', { type, code, key: code.replace('Key', '').toLowerCase(), windowsVirtualKeyCode: code.charCodeAt(code.length - 1) })
  const r = {}
  r.walk0 = await win()
  await key('keyDown', 'KeyW')
  r.walk = await win()
  await key('keyUp', 'KeyW')
  await evaluate('window.__tour.debugFly(12)')
  await sleep(500)
  r.fly = await win()
  await evaluate('window.__tour.debugFly(60)')
  await sleep(1500)
  r.high = await win()
  return r
}

/** DSH-531 TOURVIEW: 합성 맵 · 가짜 차량 빌드의 3D 견학 화면을 창으로 띄워 사람이 직접 본다(--gpu 1 권장) */
async function sceneTOURVIEW() {
  await open('#/tour')
  console.log('창이 열렸습니다. 다 보면 Chrome 창을 닫으세요.')
  await new Promise((r) => proc.once('exit', r))
  process.exit(0)
}

const SCENES = { S1: sceneS1, S2: sceneS2, S3: sceneS3, S1T: sceneS1T, UI: sceneUI, S4: sceneS4, SHOT: sceneSHOT, VIEW: sceneVIEW, TOUR: sceneTOUR, TOURVIEW: sceneTOURVIEW }

// ---------- 실행 ----------
const result = { label, dist: relative(process.cwd(), dist).replaceAll('\\', '/'), cpuThrottle: cpu, rounds, chrome: version.Browser, startedAt: new Date().toISOString(), runs: [] }
try {
  await send('Page.enable')
  await send('Runtime.enable')
  await send('Page.addScriptToEvaluateOnNewDocument', { source: `(${pageShim.toString()})(${JSON.stringify({ map: webgl })})` })
  await send('Emulation.setCPUThrottlingRate', { rate: cpu })
  await send('Emulation.setTimezoneOverride', { timezoneId: 'Asia/Seoul' })
  for (let i = 1; i <= rounds; i++) {
    const run = { round: i }
    for (const s of scenes) {
      process.stderr.write(`[${label}] round ${i} ${s} … `)
      const t = Date.now()
      run[s] = await SCENES[s]()
      process.stderr.write(`${((Date.now() - t) / 1000).toFixed(0)}s\n`)
    }
    result.runs.push(run)
  }
} finally {
  try { ws.close() } catch { /* 이미 닫힘 */ }
  proc.kill()
  server.close()
  await sleep(300)
  try { rmSync(profile, { recursive: true, force: true }) } catch { /* Chrome 이 아직 잡고 있음 */ }
}

// 반복 사이 중앙값
const med = (xs) => { const s = [...xs].sort((a, b) => a - b); return round(s[Math.floor((s.length - 1) / 2)]) }
const pick = (f) => result.runs.map(f).filter((x) => x !== undefined)
result.summary = {
  S1_typing_median_ms: scenes.includes('S1') ? { rows100: med(pick((r) => r.S1.typing.rows100.median)), rows1000: med(pick((r) => r.S1.typing.rows1000.median)), rows2000: med(pick((r) => r.S1.typing.rows2000.median)) } : undefined,
  S1_typing_max_ms: scenes.includes('S1') ? { rows100: med(pick((r) => r.S1.typing.rows100.max)), rows1000: med(pick((r) => r.S1.typing.rows1000.max)), rows2000: med(pick((r) => r.S1.typing.rows2000.max)) } : undefined,
  S1_loadMore_1600to2000_median_ms: scenes.includes('S1') ? med(pick((r) => r.S1.loadMoreLast5.median)) : undefined,
  S2_busy_ms_per_20s: scenes.includes('S2') ? med(pick((r) => r.S2.idle20s.busyMs)) : undefined,
  S2_max_task_ms: scenes.includes('S2') ? med(pick((r) => r.S2.idle20s.maxTaskMs)) : undefined,
  S2_typing_median_ms: scenes.includes('S2') ? med(pick((r) => r.S2.typingSearch.median)) : undefined,
  S2_typing_max_ms: scenes.includes('S2') ? med(pick((r) => r.S2.typingSearch.max)) : undefined,
  S3_busy_ms_per_20s: scenes.includes('S3') ? med(pick((r) => r.S3.detail20s.busyMs)) : undefined,
  S3_max_task_ms: scenes.includes('S3') ? med(pick((r) => r.S3.detail20s.maxTaskMs)) : undefined,
}
const text = JSON.stringify(result, null, 2)
if (out) { mkdirSync(dirname(resolve(out)), { recursive: true }); writeFileSync(out, text + '\n') }
console.log(JSON.stringify(result.summary, null, 2))
