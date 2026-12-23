// DSH-514 실시간 위치 공통 검증 데이터(F1) 검사 · 생성 — 시험 전용(운영 코드 · 실제 서버 API 아님).
//   node scripts/check-live-contract-vectors.ts          검사: 케이스 단언 + 저장된 공통 데이터와 같은지
//   node scripts/check-live-contract-vectors.ts --write  공통 데이터 다시 생성(scripts/fixtures/live-contract-vectors.{json,md})
// 검사 내용
//  1. 계약상 기대(role contract): 입력 로그 줄 → 서버 참고 변환(live-contract/toWire.ts) 결과 · Snapshot 이벤트가 사람이 적은 기대와 같다
//     위험 예시(role risk)도 같은 방식으로 '그 위험 출력'이 만들어지는지 확인하되, 계약상 기대로 기록하지 않는다
//  2. 계약 모양: 보낸 이벤트 · Snapshot이 모두 프론트 응답 해석(liveWireCodec v0.2)을 통과한다
//  3. 프론트 실측: 수신 모듈(LiveFeed) · 계산기(LiveTracker) 결과가 케이스 단언을 만족한다(코드는 고치지 않는다 — 지금 동작 기록)
//  4. 회귀: 전체가 저장된 공통 데이터와 같다(다르면 프론트 동작이나 케이스가 바뀐 것 — 의도했으면 --write로 다시 만들고 차이를 검토)
import assert from 'node:assert/strict'
import { readFileSync, writeFileSync } from 'node:fs'
import { fileURLToPath } from 'node:url'

import { LiveTracker } from '../src/map/position/live.ts'
import { snapshotVehicleEvents, wireEventToPosition, type LiveWireEvent } from '../src/map/position/liveContract.ts'
import { LiveFeed } from '../src/map/position/liveFeed.ts'
import { v02Codec } from '../src/map/position/liveWireCodec.ts'
import { linkKey } from '../src/map/railMapIndex.ts'
import { FakeClock, ringMap } from './live-mock.ts'
import { T0, VEHICLE, VECTOR_CASES, type ExpectWire, type FeedObserved, type FeedStep, type ObservedPosition, type TrackerObserved } from './live-contract/cases.ts'
import { CONVERSION_BASELINE, eventIdOf, snapshotEventsOf, toWireEvents, type InputLine, type LineResult } from './live-contract/toWire.ts'

const WRITE = process.argv.includes('--write')
const JSON_PATH = fileURLToPath(new URL('./fixtures/live-contract-vectors.json', import.meta.url))
const MD_PATH = fileURLToPath(new URL('./fixtures/live-contract-vectors.md', import.meta.url))
const index = ringMap(30)
const linkLength = (from: number, to: number) => index.linkByEnds.get(linkKey(from, to))?.length ?? null

let checks = 0
function ok(name: string) {
  checks++
  console.log(`ok - ${name}`)
}

/** 사람이 적은 기대 → 줄별 기대 결과(eventId · deviceId · source · eventTime은 입력 줄에서) */
function expected(lines: InputLine[], ex: ExpectWire[]): LineResult[] {
  assert.deepEqual(ex.map((e) => e.line), lines.map((_, i) => i), '기대 이벤트가 입력 줄마다 하나씩, 순서대로 있어야 한다')
  return ex.map((e) => {
    const l = lines[e.line]
    if ('dropped' in e) return { dropped: e.dropped as string }
    const { line: _line, ...fields } = e
    return { sent: { eventId: eventIdOf(l), deviceId: l.device_id, eventTime: Date.parse(l.event_time), source: l.log_type, ...fields } as unknown as LiveWireEvent }
  })
}
const sorted = (o: Record<string, unknown>) => Object.fromEntries(Object.entries(o).sort(([a], [b]) => (a < b ? -1 : 1)))
const sameResults = (a: LineResult[], b: LineResult[]) => assert.deepEqual(a.map((r) => ('sent' in r ? { sent: sorted(r.sent as never) } : r)), b.map((r) => ('sent' in r ? { sent: sorted(r.sent as never) } : r)))
const sentOf = (rs: LineResult[]) => rs.flatMap((r) => ('sent' in r ? [r.sent] : []))
const codecDelta = (events: LiveWireEvent[]) => events.length && v02Codec.decodeStream('delta', JSON.stringify({ type: 'delta', streamId: 'vectors', streamSeq: 1, serverTime: T0, events }))

function observe(tr: InstanceType<typeof LiveTracker>, at: number[]): ObservedPosition[] {
  return at.flatMap((t) => {
    const p = tr.positionOf(VEHICLE, T0 + t)
    return p ? [{ at: t, place: p.place, kind: p.kind, state: p.state, stopReason: p.stopReason ?? null, extrapolatedMm: Math.round(p.extrapolatedMm), predictionLimited: p.predictionLimited }] : []
  })
}

async function runFeed(steps: FeedStep[]): Promise<FeedObserved> {
  const clock = new FakeClock(T0)
  // 수동 전송: 열린 연결의 받는 쪽과 다음 Snapshot 응답을 들고 있다
  const conn: { handlers: { message(m: unknown): void } | null; snapshot: unknown } = { handlers: null, snapshot: null }
  const transport = { open: (h: { message(m: unknown): void }) => ((conn.handlers = h), { close: () => (conn.handlers = null) }), snapshot: () => Promise.resolve(conn.snapshot) }
  const feed = new LiveFeed(index, transport as never, { clock, feed: { reorderWindowMs: 1000, heartbeatTimeoutMs: 10_000 } })
  const flush = () => new Promise<void>((r) => setImmediate(r))
  const checkpoints: FeedObserved['checkpoints'] = []
  for (const s of steps) {
    if (s.op === 'snapshotResponse') conn.snapshot = v02Codec.decodeSnapshot(JSON.stringify(s.snapshot)) // 계약 모양 확인(Snapshot)
    else if (s.op === 'start') feed.start()
    else if (s.op === 'send') {
      const m = s.message as { type: string }
      conn.handlers?.message(v02Codec.decodeStream(m.type, JSON.stringify(m)))
    } else if (s.op === 'advance') clock.advance(s.ms)
    else if (s.op === 'checkpoint') checkpoints.push({ label: s.label, state: feed.state, resyncs: feed.stats.resyncs })
    else await flush()
  }
  await flush()
  const st = feed.stats
  const result: FeedObserved = {
    state: feed.state,
    stats: { snapshots: st.snapshots, deltas: st.deltas, duplicateEvents: st.duplicateEvents, duplicateDeltas: st.duplicateDeltas, reorderedEvents: st.reorderedEvents, resyncs: st.resyncs, resyncReasons: st.resyncReasons },
    vehicleSeq: feed.vehicleStatus(VEHICLE)?.seq ?? null,
    place: feed.positionsAt(clock.now())[0]?.place ?? null,
    checkpoints,
  }
  feed.stop()
  return result
}

const out: unknown[] = []
for (const c of VECTOR_CASES) {
  const rec: Record<string, unknown> = { id: c.id, title: c.title, invariants: c.invariants, agreement: c.agreement ?? [], refs: c.refs }
  if (c.tracker) {
    rec.tracker = []
    for (const v of c.tracker) {
      const role = v.role ?? 'contract'
      const results = toWireEvents(v.lines, v.convert)
      sameResults(results, expected(v.lines, v.expectWire))
      const sent = sentOf(results)
      codecDelta(sent)
      const tr = new LiveTracker(index)
      const ingest = sent.map((e) => `${e.kind}#${e.seq}:${tr.ingest(wireEventToPosition(e))}`)
      const observed: TrackerObserved = { ingest, positions: observe(tr, v.at) }
      const lastT = Math.max(...v.lines.map((l) => Date.parse(l.event_time) - T0))
      assert.ok(v.at.every((t) => t >= lastT), `${c.id} ${v.name}: 조회 시각은 마지막 이벤트 시각 이후여야 한다`)
      v.check(observed)
      ;(rec.tracker as unknown[]).push({
        name: v.name, role, ...(v.risk ? { risk: v.risk } : {}), ...(v.note ? { note: v.note } : {}), ...(v.convert ? { convert: v.convert } : {}),
        input: { lines: v.lines, queryAtMs: v.at },
        expected: role === 'contract' ? { contract: { results }, frontendObserved: observed } : { riskOutput: { results }, frontendObserved: observed },
      })
      ok(`${c.id} ${v.name}`)
    }
  }
  if (c.snapshot) {
    rec.snapshot = []
    for (const v of c.snapshot) {
      const role = v.role ?? 'contract'
      const sent = sentOf(toWireEvents(v.lines))
      const events = snapshotEventsOf(sent, linkLength, v.rule)
      assert.deepEqual(events.map((e) => ({ seq: e.seq, kind: e.kind })), v.expectSnapshot, `${c.id} ${v.name}: Snapshot 이벤트`)
      const vehicle = { deviceId: VEHICLE, seq: Math.max(...sent.map((e) => e.seq)), lastEventTime: Math.max(...sent.map((e) => e.eventTime)), events }
      v02Codec.decodeSnapshot(JSON.stringify({ type: 'snapshot', streamId: 'vectors', streamSeq: 0, serverTime: T0, vehicles: [vehicle] }))
      const tr = new LiveTracker(index)
      const ingest = snapshotVehicleEvents(vehicle).map((e) => `${e.k}:${tr.ingest(e)}`)
      const observed: TrackerObserved = { ingest, positions: observe(tr, v.at) }
      v.check(observed)
      ;(rec.snapshot as unknown[]).push({
        name: v.name, role, rule: v.rule, ...(v.risk ? { risk: v.risk } : {}), input: { lines: v.lines, queryAtMs: v.at },
        expected: role === 'contract' ? { contract: { snapshotVehicle: vehicle }, frontendObserved: observed } : { riskOutput: { snapshotVehicle: vehicle }, frontendObserved: observed },
      })
      ok(`${c.id} ${v.name}`)
    }
  }
  if (c.feed) {
    rec.feed = []
    for (const v of c.feed) {
      const observed = await runFeed(v.steps)
      v.check(observed)
      ;(rec.feed as unknown[]).push({ name: v.name, role: 'contract', input: { steps: v.steps }, expected: { frontendObserved: observed } })
      ok(`${c.id} ${v.name}`)
    }
  }
  out.push(rec)
}

const fixture = {
  schema: 'dsh514-live-contract-vectors',
  version: 2,
  contract: '기준 계약 v0.2(docs/impl/DSH-514_실제_레일_맵/live-api-contract-proposal.md). D1 · D3 · D4 · D5는 v0.3 검토 초안(live-api-contract-v0.3-draft.md) — 합의 전',
  note: '모든 값은 지어낸 것(실제 로그 · 맵 아님). role contract의 expected.contract = 계약상 기대(서버 · 프론트 합의 대상), role risk의 expected.riskOutput = 서버가 만들면 안 되는 출력, expected.frontendObserved = 지금 프론트 계산기 · 수신 모듈 실측(참고 · 회귀). agreement가 있는 케이스는 서버 담당자 협의 전',
  conversionBaseline: CONVERSION_BASELINE,
  time: { t0: new Date(T0).toISOString(), unit: 'ms' },
  map: { kind: 'ringMap(30) — scripts/live-mock.ts', links: index.map.links.map((l) => ({ id: l.id, from: l.from, to: l.to, lengthMm: l.length })) },
  cases: out,
}

if (WRITE) {
  writeFileSync(JSON_PATH, `${JSON.stringify(fixture, null, 1)}\n`)
  writeFileSync(MD_PATH, markdown(fixture))
  console.log(`\n공통 데이터를 다시 썼습니다: ${JSON_PATH}`)
} else {
  const saved = JSON.parse(readFileSync(JSON_PATH, 'utf8'))
  assert.deepEqual(JSON.parse(JSON.stringify(fixture)), saved, '공통 데이터와 다릅니다 — 프론트 동작이나 케이스가 바뀌었으면 --write로 다시 만들고 차이를 검토하세요')
  ok('저장된 공통 데이터(scripts/fixtures/live-contract-vectors.json)와 같음')
  assert.equal(readFileSync(MD_PATH, 'utf8'), markdown(saved), '요약(.md)이 공통 데이터(.json)와 다릅니다 — --write로 다시 만드세요')
  ok('요약(scripts/fixtures/live-contract-vectors.md)이 공통 데이터와 같음')
}
console.log(`\n${checks}개 통과`)

// ---------------------------------------------------------------- 사람이 읽는 요약(서버 담당자 검토용)
function markdown(f: Record<string, any>): string {
  const esc = (s: string) => s.replaceAll('|', '\\|')
  const lineText = (l: InputLine) => `${l.log_type} ${l.event_group}/${l.event_name} ${JSON.stringify(l.data)}`
  const fields = (e: Record<string, unknown>) => {
    const { eventId: _i, deviceId: _d, source: _s, eventTime: _t, seq: _q, kind: _k, ...rest } = e
    return Object.keys(rest).length ? JSON.stringify(rest) : ''
  }
  const resultText = (r: LineResult) => ('dropped' in r ? `보내지 않음(${r.dropped})` : `seq ${(r.sent as unknown as Record<string, unknown>).seq} \`${r.sent.kind}\` ${fields(r.sent as unknown as Record<string, unknown>)}`)
  const posText = (p: ObservedPosition) => `t${p.at}: ${'node' in p.place ? `노드 ${p.place.node}` : `링크 ${p.place.link} · ${p.place.offset} mm`} · ${p.kind} · ${p.state}${p.stopReason ? ` · ${p.stopReason}` : ''}${p.predictionLimited ? ' · 예측 상한' : ''}`
  const roleTag = (v: Record<string, any>) => (v.role === 'risk' ? '⚠ **위험 예시(서버가 만들면 안 되는 출력 — 계약상 기대 아님)**' : '✅ **계약**')
  const rows: string[] = []
  rows.push('# DSH-514 실시간 위치 공통 검증 데이터(F1) — 요약', '')
  rows.push('> 자동 생성(`node scripts/check-live-contract-vectors.ts --write`) — 직접 고치지 말 것. 원본: `scripts/live-contract/cases.ts` · `toWire.ts`, 데이터: `live-contract-vectors.json`.', '')
  rows.push('- **모든 값은 지어낸 것**이다(실제 로그 · 실제 맵 아님). 로그 줄 필드 이름만 Kafka `oht.logs.v1` 메시지(`log_type` · `event_group` · `event_name` · `data`)를 따른다.')
  rows.push(`- 시각: T0 = ${f.time.t0}, \`t\`는 T0 기준 ms. 차량 \`${VEHICLE}\`. 맵: 시험용 고리 맵 — 노드 1 ~ 30, 링크 i → i+1 1,000 mm(링크 id = 출발 노드), 분기 1 · 11 · 21에서 지름길 1 → 6(31) · 11 → 16(32) · 21 → 26(33), 각 4,000 mm.`)
  rows.push(`- 기준 계약: ${f.contract}.`)
  rows.push('- ✅ **계약** = 입력 줄마다 서버가 보내야 할 계약 이벤트 · Snapshot(서버 · 프론트 합의 대상). ⚠ **위험 예시** = 서버가 만들면 안 되는 출력과 그때의 프론트 동작. **프론트 실측** = 지금 프론트 계산기 · 수신 모듈 결과(참고 · 회귀용).')
  rows.push('- 🔶 **협의 필요** 표시는 서버 담당자 결정 전인 항목이다(D1 · D3).', '')
  rows.push('**계약상 기대가 전제하는 변환 기준선** — 서버가 아래 선택을 바꾸면(줄이기 · 정렬 대기) 이벤트 수 · seq가 달라지므로 그 기대는 따로 만든다', '')
  for (const [k, v] of Object.entries(f.conversionBaseline)) rows.push(`- \`${k}\`: ${v}`)
  rows.push('')
  for (const c of f.cases as Record<string, any>[]) {
    rows.push(`## ${c.id}. ${c.title}`, '')
    for (const a of c.agreement) rows.push(`> 🔶 **협의 필요 ${a.id}**: ${a.question}`, '')
    rows.push('**불변조건**', '', ...c.invariants.map((s: string) => `- ${s}`), '')
    for (const v of c.tracker ?? []) {
      const res = (v.expected.contract ?? v.expected.riskOutput).results
      rows.push(`${roleTag(v)} — ${v.name}${v.risk ? ` — 위험: ${v.risk}` : ''}${v.note ? ` — ${v.note}` : ''}${v.convert ? ` — 변환 옵션 ${JSON.stringify(v.convert)}` : ''}`, '')
      rows.push(`| 입력 줄(t) | ${v.role === 'risk' ? '이렇게 보내면(위험 출력)' : '계약상 기대'} |`, '|---|---|')
      v.input.lines.forEach((l: InputLine, i: number) => rows.push(`| t${Date.parse(l.event_time) - T0} ${esc(lineText(l))} | ${esc(resultText(res[i]))} |`))
      rows.push('', `프론트 실측: 넣은 결과 ${v.expected.frontendObserved.ingest.join(', ') || '(없음)'} / 위치 ${v.expected.frontendObserved.positions.map(posText).join(' · ') || '(관측 없음)'}`, '')
    }
    for (const v of c.snapshot ?? []) {
      const veh = (v.expected.contract ?? v.expected.riskOutput).snapshotVehicle
      rows.push(`${roleTag(v)} — ${v.name} (규칙 ${v.rule})${v.risk ? ` — 위험: ${v.risk}` : ''}`, '')
      rows.push('| 입력 줄(t) |', '|---|', ...v.input.lines.map((l: InputLine) => `| t${Date.parse(l.event_time) - T0} ${esc(lineText(l))} |`), '')
      rows.push(`${v.role === 'risk' ? '이 규칙의 Snapshot 차량 events' : '기대 Snapshot 차량 events'}(차량 seq ${veh.seq}):`, '', ...veh.events.map((e: Record<string, unknown>) => `- seq ${e.seq} \`${e.kind}\` ${fields(e)}`), '')
      rows.push(`프론트 실측(Snapshot으로 다시 세움): ${v.expected.frontendObserved.positions.map(posText).join(' · ')}`, '')
    }
    for (const v of c.feed ?? []) {
      const o = v.expected.frontendObserved
      const cps = o.checkpoints.length ? ` · 중간 점검 ${o.checkpoints.map((x: Record<string, unknown>) => `${x.label}: ${x.state} · 재동기화 ${x.resyncs}`).join(', ')}` : ''
      rows.push(`✅ **계약(수신 모듈)** — ${v.name} (계약 메시지 단계 ${v.input.steps.length}개 — JSON 참고) → 프론트 실측: 상태 ${o.state}, 차량 seq ${o.vehicleSeq}, ${JSON.stringify(o.stats)}${cps}`, '')
    }
    rows.push(`근거: ${c.refs.join(' · ')}`, '')
  }
  return `${rows.join('\n')}\n`
}
