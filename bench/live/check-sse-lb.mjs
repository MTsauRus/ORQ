// DSH-530 실시간 위치 SSE를 LB(api 여러 대, 라운드 로빈) 뒤에서 재는 도구. 로그 원문 · 차량 내용은 찍지 않고 숫자만.
//
//   node bench/live/check-sse-lb.mjs --base http://<LB>:18600 --clients 20 --seconds 60 [--mode inline|split] [--out f.json]
//
// inline: GET /api/v1/live/stream?snapshot=true 하나만(첫 메시지 Snapshot) — DSH-530 화면 방식
// split : 예전 방식 — 스트림을 열고 헤더를 받은 뒤 GET /api/v1/live/snapshot 을 따로(LB가 다른 api로 보낼 수 있음)
// 연결마다: Snapshot까지 걸린 시간 · Snapshot과 스트림의 streamId 일치 · 이어 붙인 Delta 순번 빈틈 · 받은 바이트 · 메시지 수.
// Node 22 이상(내장 fetch).
const args = Object.fromEntries(process.argv.slice(2).reduce((a, x, i, all) => (x.startsWith('--') ? [...a, [x.slice(2), all[i + 1]]] : a), []))
const base = args.base ?? 'http://127.0.0.1:18600'
const clients = Number(args.clients ?? 10)
const seconds = Number(args.seconds ?? 30)
const mode = args.mode ?? 'inline'
const out = args.out ?? null

function parser(onEvent) {
  let buf = ''
  return (chunk) => {
    buf += chunk
    for (;;) {
      const i = buf.indexOf('\n\n')
      if (i < 0) break
      const block = buf.slice(0, i)
      buf = buf.slice(i + 2)
      let event = 'message'
      const data = []
      for (const line of block.split('\n')) {
        if (line.startsWith('event:')) event = line.slice(6).trim()
        else if (line.startsWith('data:')) data.push(line.slice(5).replace(/^ /, ''))
      }
      onEvent(event, data.join('\n'))
    }
  }
}

async function client(k) {
  const r = { k, ok: false, firstEvent: null, snapshotMs: null, snapStreamId: null, streamIds: new Set(), snapSeq: null, deltas: 0, gaps: 0,
    lastSeq: null, bytes: 0, snapshotBytes: 0, heartbeats: 0, mismatch: false, error: null, status: null }
  const ac = new AbortController()
  const t0 = performance.now()
  const timer = setTimeout(() => ac.abort(), seconds * 1000)
  const pending = []
  const apply = (d) => {
    if (r.lastSeq !== null && d.streamSeq <= r.lastSeq) return
    if (r.lastSeq !== null && d.streamSeq !== r.lastSeq + 1) r.gaps++
    r.lastSeq = d.streamSeq
    r.deltas++
  }
  try {
    const res = await fetch(`${base}/api/v1/live/stream${mode === 'inline' ? '?snapshot=true' : ''}`, { headers: { Accept: 'text/event-stream' }, signal: ac.signal })
    r.status = res.status
    if (!res.ok) throw new Error(`stream HTTP ${res.status}`)
    let snapP = null
    if (mode === 'split') {
      snapP = fetch(`${base}/api/v1/live/snapshot`, { signal: ac.signal }).then(async (s) => {
        const text = await s.text()
        if (!s.ok) throw new Error(`snapshot HTTP ${s.status}`)
        r.snapshotBytes = text.length
        const snap = JSON.parse(text)
        r.snapshotMs = Math.round(performance.now() - t0)
        r.snapStreamId = snap.streamId
        r.snapSeq = snap.streamSeq
        r.lastSeq = snap.streamSeq
        for (const d of pending.splice(0)) if (d.streamId === snap.streamId) apply(d)
      })
    }
    const push = parser((event, data) => {
      if (r.firstEvent === null) r.firstEvent = event
      const m = JSON.parse(data)
      if (m.streamId) r.streamIds.add(m.streamId)
      if (event === 'snapshot') {
        r.snapshotBytes = data.length
        r.snapshotMs = Math.round(performance.now() - t0)
        r.snapStreamId = m.streamId
        r.snapSeq = m.streamSeq
        r.lastSeq = m.streamSeq
      } else if (event === 'delta') {
        if (r.snapStreamId === null) pending.push(m)
        else {
          if (m.streamId !== r.snapStreamId) r.mismatch = true
          else apply(m)
        }
      } else if (event === 'heartbeat') r.heartbeats++
    })
    const reader = res.body.getReader()
    const dec = new TextDecoder()
    for (;;) {
      const { done, value } = await reader.read()
      if (done) break
      r.bytes += value.length
      push(dec.decode(value, { stream: true }))
    }
    if (snapP) await snapP
  } catch (e) {
    if (e.name !== 'AbortError') r.error = String(e.message ?? e)
  } finally {
    clearTimeout(timer)
  }
  if (r.snapStreamId !== null) for (const id of r.streamIds) if (id !== r.snapStreamId) r.mismatch = true
  r.ok = !r.error && r.snapStreamId !== null && !r.mismatch && r.gaps === 0
  r.streamIds = [...r.streamIds].length
  return r
}

const t0 = Date.now()
const rs = await Promise.all(Array.from({ length: clients }, (_, k) => client(k)))
const med = (xs) => { const s = xs.filter((x) => x !== null).sort((a, b) => a - b); return s.length ? s[Math.floor(s.length / 2)] : null }
const summary = {
  mode, base, clients, seconds, startedAt: new Date(t0).toISOString(),
  ok: rs.filter((r) => r.ok).length,
  mismatch: rs.filter((r) => r.mismatch).length,
  gaps: rs.reduce((a, r) => a + r.gaps, 0),
  errors: rs.filter((r) => r.error).map((r) => r.error),
  firstEvents: rs.reduce((a, r) => ((a[r.firstEvent] = (a[r.firstEvent] ?? 0) + 1), a), {}),
  distinctSnapshotStreamIds: new Set(rs.map((r) => r.snapStreamId).filter(Boolean)).size,
  snapshotMsMedian: med(rs.map((r) => r.snapshotMs)),
  snapshotBytesMedian: med(rs.map((r) => r.snapshotBytes)),
  deltasMedian: med(rs.map((r) => r.deltas)),
  heartbeatsMedian: med(rs.map((r) => r.heartbeats)),
  mbitPerSecPerClient: Math.round((med(rs.map((r) => r.bytes)) * 8) / seconds / 1e4) / 100,
}
console.log(JSON.stringify(summary, null, 1))
if (out) (await import('node:fs')).writeFileSync(out, JSON.stringify({ summary, clients: rs }, null, 1) + '\n')
