// BUF-304 화면 캡처(E10). 로컬 Chrome을 헤드리스로 띄워 DevTools 프로토콜로 로그 조회 화면을 조작하고 PNG를 남긴다.
// 합성 장비 DEMO-0001(demo_data.py)만 조회한다. 시뮬레이터 원문이 화면에 나오지 않게 하려는 것이다(대외비 §0).
//
//   node bench/noise/screenshot.mjs http://127.0.0.1:15473/ docs/impl/BUF-304_노이즈_분류_요약/img
//
// Node 22 이상(내장 fetch · WebSocket). Chrome 경로는 CHROME 환경변수로 바꾼다.

import { spawn } from 'node:child_process'
import { mkdirSync, mkdtempSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

const url = process.argv[2] ?? 'http://127.0.0.1:15473/'
const outDir = process.argv[3] ?? '.'
const chrome = process.env.CHROME ?? 'C:/Program Files/Google/Chrome/Application/chrome.exe'
const port = 9334
const sleep = (ms) => new Promise((r) => setTimeout(r, ms))

mkdirSync(outDir, { recursive: true })
const profile = mkdtempSync(join(tmpdir(), 'buf304-shot-'))
const proc = spawn(chrome, [
  '--headless=new',
  `--remote-debugging-port=${port}`,
  `--user-data-dir=${profile}`,
  '--hide-scrollbars',
  '--lang=ko-KR',
  'about:blank',
])

let targets = null
for (let i = 0; i < 50 && !targets; i++) {
  await sleep(200)
  try {
    targets = await (await fetch(`http://127.0.0.1:${port}/json/list`)).json()
  } catch {
    // 아직 안 떴다
  }
}
const ws = new WebSocket(targets.find((t) => t.type === 'page').webSocketDebuggerUrl)
await new Promise((r) => (ws.onopen = r))
let seq = 0
const pending = new Map()
ws.onmessage = (e) => {
  const m = JSON.parse(e.data)
  if (m.id && pending.has(m.id)) {
    pending.get(m.id)(m)
    pending.delete(m.id)
  }
}
const send = (method, params = {}) =>
  new Promise((r) => {
    const id = ++seq
    pending.set(id, r)
    ws.send(JSON.stringify({ id, method, params }))
  })
// 호출마다 블록으로 감싼다(전역에 같은 const를 두 번 선언하면 SyntaxError로 아무것도 안 바뀐다).
const run = async (expr) => {
  const r = (await send('Runtime.evaluate', { expression: `{ ${expr} }`, returnByValue: true })).result
  if (r.exceptionDetails) throw new Error(r.exceptionDetails.exception?.description ?? 'evaluate failed')
  return r
}

const SETV = `const setv=(el,v)=>{Object.getOwnPropertyDescriptor(Object.getPrototypeOf(el),'value').set.call(el,v);
  el.dispatchEvent(new Event('input',{bubbles:true}));el.dispatchEvent(new Event('change',{bubbles:true}))};`

async function shot(name, maxHeight = 2600) {
  const m = await send('Page.getLayoutMetrics')
  const { width, height } = m.result.cssContentSize
  const r = await send('Page.captureScreenshot', {
    format: 'png',
    captureBeyondViewport: true,
    clip: { x: 0, y: 0, width, height: Math.min(height, maxHeight), scale: 1 },
  })
  writeFileSync(join(outDir, name), Buffer.from(r.result.data, 'base64'))
  console.log('saved', name, width, Math.min(height, maxHeight))
}

await send('Page.enable')
await send('Emulation.setDeviceMetricsOverride', { width: 1440, height: 1000, deviceScaleFactor: 1, mobile: false })
await send('Emulation.setTimezoneOverride', { timezoneId: 'Asia/Seoul' })
await send('Page.navigate', { url })
await sleep(2500)

// 1. 기본 보기(반복·주기 숨김) + 종류별 요약 펼침
await run(`${SETV}
  const i=document.querySelectorAll('.query-form input');
  setv(i[0],'DEMO-0001');setv(i[1],'2030-01-01T00:00:00');setv(i[2],'2030-01-01T01:00:00');setv(i[3],'100');
  document.querySelector('.query-form button[type=submit]').click();`)
await sleep(2500)
await run(`[...document.querySelectorAll('.noise-panel button')].find(b=>b.textContent.includes('종류별 요약')).click()`)
await sleep(800)
await shot('ui-1-default-hidden.png')

// 2. 모두 보기: 숨겨질 행에 주기 · 반복 배지
await run(`${SETV} setv(document.querySelector('.query-form select'),'include')`)
await sleep(2500)
await shot('ui-2-all.png')

// 3. 숨긴 것만 보기 → 첫 행 상세(원문)
await run(`${SETV} setv(document.querySelector('.query-form select'),'only')`)
await sleep(2500)
await run(`document.querySelector('.logs-table tbody tr').click()`)
await sleep(800)
await shot('ui-3-only-detail.png', 1400)

ws.close()
proc.kill()
