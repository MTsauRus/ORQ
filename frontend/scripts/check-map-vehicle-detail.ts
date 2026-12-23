// DSH-514 전체 관제 OHT 상세 검사 — 지어낸 맵 · 지어낸 위치(실제 맵 · 로그 없음). 실행: npm run test:map
// 요약: 없는 값은 지어내지 않고 '확인 불가', 운행 상태는 위치 계산 결과라고 밝힘, 베이는 맵에서 하나로 정해질 때만, 사라진 차량.
// 선택 = 상세 관제 화면(D안 단일 화면): 고르면 바로 상세, 다른 차량은 그 차량으로, 닫으면(null) 전체 관제 지도. 부품은 모두 확인 불가.
// 지도 그리기 멈춤은 상세 화면이 실제로 덮을 때만(선택 상태와 따로). 요약 칸은 요약 표 그대로.
import assert from 'node:assert/strict'

import type { LivePosition } from '../src/map/position/live.ts'
import { getLiveDetail, getSelectedLiveVehicle, liveMapDrawPaused, setLiveMapCovered, setSelectedLiveVehicle, subscribeSelectedLiveVehicle } from '../src/map/position/liveSession.ts'
import { OHT_PARTS, OHT_PART_IDS } from '../src/map/oht3d/ohtParts.ts'
import { PROVISIONAL_PARTS, SUMMARY_CHIPS, UNKNOWN, delayRows, describePart, describePlace, partSelectionFor, selectedPartFor, summarizeVehicle, summaryChips } from '../src/map/position/vehicleSummary.ts'
import { indexRailMap } from '../src/map/railMapIndex.ts'
import { parseRailMap } from '../src/map/validate.ts'

let passed = 0
async function check(name: string, fn: () => Promise<void> | void) {
  setSelectedLiveVehicle(null)
  await fn()
  passed++
  console.log(`ok - ${name}`)
}

// 지어낸 맵: 1 → 2 → 3(베이 A), 3 → 4(베이 B). 노드 3은 두 베이에 걸침
const index = indexRailMap(
  parseRailMap({
    schemaVersion: 1,
    unit: 'mm',
    source: { format: 'test', converter: 'test@1', fileName: 'test.xlsx', fileBytes: 1, modifiedAt: '2030-01-01T00:00:00Z', sha256: 'detail', loadedAt: '2030-01-01T00:00:00Z' },
    bounds: { minX: 0, minY: 0, maxX: 3000, maxY: 0 },
    idRules: { node: 'test', link: 'test' },
    nodes: [1, 2, 3, 4].map((id) => ({ id, name: `n${id}`, x: (id - 1) * 1000, y: 0, zcu: null, zcuRole: 'none' })),
    links: [
      { id: 11, name: 'l11', from: 1, to: 2, bay: 'A', length: 1000, curve: false },
      { id: 12, name: 'l12', from: 2, to: 3, bay: 'A', length: 1000, curve: false },
      { id: 13, name: 'l13', from: 3, to: 4, bay: 'B', length: 1000, curve: false },
    ],
    bays: [
      { id: 'A', kind: 'intrabay', neighbors: [], bounds: { minX: 0, minY: 0, maxX: 2000, maxY: 0 } },
      { id: 'B', kind: 'intrabay', neighbors: [], bounds: { minX: 2000, minY: 0, maxX: 3000, maxY: 0 } },
    ],
    equipment: [],
    ports: [],
    zcus: [],
    vehicleTypes: [],
    assumptions: [],
    warnings: [],
  }),
)
const T = Date.UTC(2030, 0, 1, 0, 0, 30)
const row = (s: ReturnType<typeof summarizeVehicle>, label: string) => s.rows.find((r) => r.label === label)!

await check('요약: 관측값이 있는 차량 — 위치 · 베이 · 상태(계산 결과라고 밝힘) · 속도(상태 송신 값) · 시각 · 근거', () => {
  const p: LivePosition = { vehicleId: 'V-1', kind: 'observed', place: { link: 12, offset: 400 }, at: T, observedAt: T - 2000, lastHeardAt: T - 1000, state: 'moving', velocity: 2500, extrapolatedMm: 1500, predictionLimited: false }
  const s = summarizeVehicle(index, 'V-1', p, { deviceId: 'V-1', seq: 9, lastEventTime: T - 1000, pending: 0, stale: false }, T)
  assert.equal(s.present, true)
  assert.equal(row(s, '차량 ID').value, 'V-1')
  assert.equal(row(s, '현재 위치').value, '링크 12 · 노드 2에서 0.4 m')
  assert.match(row(s, '현재 위치').note!, /마지막 관측 뒤 1\.5 m 진행/)
  assert.equal(row(s, '베이').value, 'A')
  assert.equal(row(s, '운행 상태').value, '주행')
  assert.match(row(s, '운행 상태').note!, /위치 계산 결과.*장비가 보고한 상태가 아님/)
  assert.equal(row(s, '현재 속도').value, '2.50 m/s')
  assert.match(row(s, '현재 속도').note!, /상태 송신/)
  assert.match(row(s, '마지막 관측').value, /2초 전/)
  assert.match(row(s, '마지막 로그 수신').value, /1초 전/)
  assert.equal(row(s, '위치 근거').value, '관측')
})

await check('요약: 데이터에 없는 값은 지어내지 않고 확인 불가(속도 없음 · 베이를 하나로 못 정함 · 수신 기록 없음)', () => {
  // 노드 3은 베이 A · B 레일이 만나는 곳 → 베이 확인 불가
  const p: LivePosition = { vehicleId: 'V-2', kind: 'estimated', place: { node: 3 }, at: T, observedAt: T - 5000, state: 'unknown', extrapolatedMm: 0, predictionLimited: false }
  const s = summarizeVehicle(index, 'V-2', p, null, T)
  assert.equal(row(s, '현재 위치').value, '노드 3')
  assert.match(row(s, '현재 위치').note!, /추정/)
  assert.equal(row(s, '베이').value, UNKNOWN)
  assert.equal(row(s, '현재 속도').value, UNKNOWN)
  assert.equal(row(s, '마지막 로그 수신').value, UNKNOWN)
  assert.equal(row(s, '운행 상태').value, '상태 근거 없음')
  assert.equal(row(s, '위치 근거').value, '추정(보간)')
  for (const r of s.rows) if (r.value === UNKNOWN) assert.equal(r.unknown, true)
})

await check('요약: 무수신 · 오래됨은 수신 칸에 따로 표시, 멈춘 이유도 함께', () => {
  const p: LivePosition = { vehicleId: 'V-3', kind: 'observed', place: { node: 2 }, at: T, observedAt: T - 15_000, lastHeardAt: T - 15_000, state: 'offline', stopReason: 'ambiguous', extrapolatedMm: 0, predictionLimited: true }
  const s = summarizeVehicle(index, 'V-3', p, { deviceId: 'V-3', seq: 3, lastEventTime: T - 15_000, pending: 0, stale: true }, T)
  assert.equal(row(s, '운행 상태').value, '무수신')
  assert.match(row(s, '운행 상태').note!, /갈림길/)
  assert.match(row(s, '마지막 로그 수신').note!, /오래됨/)
  assert.equal(row(s, '베이').value, 'A') // 노드 2는 베이 A 레일만
})

await check('요약: 지도에서 사라진 차량은 위치 칸을 모두 확인 불가로(안전하게 빈 상태)', () => {
  const s = summarizeVehicle(index, 'V-9', undefined, null, T)
  assert.equal(s.present, false)
  assert.equal(s.stateColor, null)
  assert.equal(row(s, '차량 ID').value, 'V-9')
  for (const label of ['현재 위치', '베이', '운행 상태', '현재 속도', '마지막 관측', '마지막 로그 수신', '위치 근거']) assert.equal(row(s, label).value, UNKNOWN, label)
})

await check('명령 위치는 실제 위치가 아니라고 밝힌다', () => {
  const p: LivePosition = { vehicleId: 'V-4', kind: 'commanded', place: { node: 4 }, at: T, observedAt: T, state: 'stopped', extrapolatedMm: 0, predictionLimited: false }
  const s = summarizeVehicle(index, 'V-4', p, null, T)
  assert.equal(row(s, '위치 근거').value, '명령')
  assert.match(row(s, '위치 근거').note!, /실제 위치 아님/)
  assert.deepEqual(describePlace(index, p), { where: '노드 4', bay: 'B' })
})

await check('선택 = 상세 화면: 고르면 바로 그 차량(중간 단계 없음) · 다른 차량으로 바로 전환 · 같은 값은 알리지 않음 · 닫으면 전체 관제', () => {
  let n = 0
  const off = subscribeSelectedLiveVehicle(() => n++)
  setSelectedLiveVehicle('OHT-0001')
  assert.deepEqual(getLiveDetail(), { vehicleId: 'OHT-0001' })
  setSelectedLiveVehicle('OHT-0001')
  assert.equal(n, 1, '같은 차량을 다시 골라도 알리지 않음')
  setSelectedLiveVehicle('OHT-0002')
  assert.equal(getSelectedLiveVehicle(), 'OHT-0002')
  setSelectedLiveVehicle(null)
  assert.deepEqual(getLiveDetail(), { vehicleId: null })
  setSelectedLiveVehicle(null)
  assert.equal(n, 3)
  off()
})

await check('지도 그리기 멈춤: 상세 화면이 덮을 때만(차량을 골라도 덮개가 없으면 멈추지 않음), 걷으면 바로 다시 그림', () => {
  assert.equal(liveMapDrawPaused(), false)
  setSelectedLiveVehicle('OHT-0001')
  assert.equal(liveMapDrawPaused(), false, '선택만으로는 멈추지 않음(화면 코드를 못 받으면 지도가 멈추면 안 됨)')
  setLiveMapCovered(true)
  assert.equal(liveMapDrawPaused(), true)
  setLiveMapCovered(false)
  assert.equal(liveMapDrawPaused(), false)
})

await check('요약 칸 4개: 요약 표 값 그대로(새 값 없음), 위치가 없으면 모두 확인 불가', () => {
  const p: LivePosition = { vehicleId: 'V-1', kind: 'observed', place: { node: 1 }, at: T, observedAt: T, state: 'moving', extrapolatedMm: 0, predictionLimited: false, velocity: 1500 }
  const s = summarizeVehicle(index, 'V-1', p, null, T)
  const chips = summaryChips(s)
  assert.deepEqual(chips.map((c) => c.label), SUMMARY_CHIPS.map(([l]) => l))
  for (const [label, from] of SUMMARY_CHIPS) assert.equal(chips.find((c) => c.label === label)!.value, row(s, from).value, label)
  const gone = summaryChips(summarizeVehicle(index, 'V-9', undefined, null, T))
  assert.ok(gone.every((c) => c.value === UNKNOWN && c.unknown && c.short === UNKNOWN))
})

await check('요약 칸 짧은 값(DSH-518): 위치는 베이가 정해지면 베이 · 아니면 위치 그대로, 최근 로그는 경과 시간만(툴팁 값은 요약 표 그대로)', () => {
  const chip = (s: ReturnType<typeof summarizeVehicle>, label: string) => summaryChips(s).find((c) => c.label === label)!
  const onBay: LivePosition = { vehicleId: 'V-1', kind: 'observed', place: { link: 12, offset: 400 }, at: T, observedAt: T, lastHeardAt: T - 5000, state: 'moving', extrapolatedMm: 0, predictionLimited: false }
  const a = summarizeVehicle(index, 'V-1', onBay, { deviceId: 'V-1', seq: 1, lastEventTime: T - 5000, pending: 0, stale: false }, T)
  assert.equal(chip(a, '위치').short, 'A')
  assert.equal(chip(a, '위치').value, row(a, '현재 위치').value)
  assert.equal(chip(a, '최근 로그').short, '5초 전')
  assert.equal(chip(a, '최근 로그').value, row(a, '마지막 로그 수신').value)
  assert.equal(chip(a, '속도').short, chip(a, '속도').value)
  // 노드 3은 베이 A · B가 만나 베이를 못 정함 → 위치 값 그대로
  const atJoin: LivePosition = { vehicleId: 'V-2', kind: 'estimated', place: { node: 3 }, at: T, observedAt: T, state: 'unknown', extrapolatedMm: 0, predictionLimited: false }
  const b = summarizeVehicle(index, 'V-2', atJoin, null, T)
  assert.equal(chip(b, '위치').short, '노드 3')
  assert.equal(chip(b, '최근 로그').short, UNKNOWN)
})

await check('부품 상태: 잠정 분류 6개 모두 확인 불가 — 근거 없는 정상 · 이상을 만들지 않는다, 부품 ID · 이름 · 순서는 3D 모델 계약과 같음', () => {
  assert.equal(PROVISIONAL_PARTS.length, 6)
  assert.ok(PROVISIONAL_PARTS.every((p) => p.tone === 'unknown'))
  assert.deepEqual(
    PROVISIONAL_PARTS.map((p) => p.id),
    [...OHT_PART_IDS],
  )
  assert.deepEqual(
    PROVISIONAL_PARTS.map((p) => p.name),
    OHT_PARTS.map((p) => p.name),
  )
  assert.ok(PROVISIONAL_PARTS.every((p) => p.updatedAt === undefined))
})

await check('선택 부품 상세: 근거 없는 부품은 상태 확인 불가 · 최근 갱신 — · 부품별 로그 연결 안 됨(지어내지 않음)', () => {
  const rows = describePart(PROVISIONAL_PARTS.find((p) => p.id === 'hoist')!)
  const r = (label: string) => rows.find((x) => x.label === label)!
  assert.equal(r('부품').value, '승강부')
  assert.equal(r('현재 상태').value, '확인 불가')
  assert.equal(r('상태 확인').value, '확인할 수 없음')
  assert.equal(r('최근 갱신').value, '—')
  assert.equal(r('부품별 로그').value, '연결 안 됨')
  assert.match(r('부품별 로그').note!, /차량 전체/)
  for (const x of rows.slice(1)) assert.equal(x.unknown, true, x.label)
  // 상태 API가 생겼을 때의 모양(시험용 입력 — 실제 데이터 아님): 확인 가능 · 갱신 시각 표시
  const known = describePart({ id: 'drive', name: '주행부', tone: 'warn', updatedAt: Date.UTC(2030, 0, 1, 3, 4, 5), note: '시험용' }, Date.UTC(2030, 0, 1, 3, 4, 15))
  assert.equal(known.find((x) => x.label === '현재 상태')!.value, '주의')
  assert.equal(known.find((x) => x.label === '상태 확인')!.value, '가능')
  assert.match(known.find((x) => x.label === '최근 갱신')!.value, /10초 전/)
})

await check('부품 선택은 차량에 묶임: 다른 차량이면 선택 없음(초기화), 같은 차량이면 그대로, 차량 없음이면 없음', () => {
  const sel = { vehicleId: 'OHT-0001', partId: 'gripper' as const }
  assert.equal(selectedPartFor(sel, 'OHT-0001'), 'gripper')
  assert.equal(selectedPartFor(sel, 'OHT-0002'), null)
  assert.equal(selectedPartFor(sel, null), null)
  assert.equal(selectedPartFor({ vehicleId: null, partId: 'drive' }, null), null)
})

await check('부품 선택 초기화: A에서 고른 뒤 B로 갔다 A로 돌아와도 A의 옛 선택이 되살아나지 않음, 닫으면(null) 지움, 같은 차량이면 같은 객체(상태 변경 없음)', () => {
  let sel: { vehicleId: string | null; partId: 'gripper' | null } = { vehicleId: 'OHT-0001', partId: 'gripper' }
  assert.equal(partSelectionFor(sel, 'OHT-0001'), sel) // 2D ↔ 3D 지도 전환처럼 차량이 같으면 그대로
  sel = partSelectionFor(sel, 'OHT-0002') as typeof sel
  assert.deepEqual(sel, { vehicleId: null, partId: null })
  assert.equal(selectedPartFor(partSelectionFor(sel, 'OHT-0001'), 'OHT-0001'), null)
  assert.deepEqual(partSelectionFor({ vehicleId: 'OHT-0001', partId: 'gripper' }, null), { vehicleId: null, partId: null })
  const empty = { vehicleId: null, partId: null }
  assert.equal(partSelectionFor(empty, 'OHT-0009'), empty)
})

await check('표시 지연 행: 생략하면 없음, 추정 중(NaN)은 확인 불가, 0은 없음(끔), 그 밖은 초 한 자리와 무엇이 늦는지 설명', () => {
  assert.deepEqual(delayRows(undefined), [])
  const [est] = delayRows(Number.NaN)
  assert.equal(est.value, '추정 중')
  assert.equal(est.unknown, true)
  assert.equal(delayRows(0)[0].value, '없음')
  const [d] = delayRows(1234)
  assert.equal(d.value, '1.2초')
  assert.equal(d.short, '1.2초')
  assert.match(d.note!, /위치 · 운행 상태 · 무수신.*1\.2초 전/)
  const p: LivePosition = { vehicleId: 'V-1', kind: 'observed', place: { link: 12, offset: 400 }, at: T, observedAt: T - 2000, lastHeardAt: T - 1000, state: 'moving', extrapolatedMm: 0, predictionLimited: false }
  const withDelay = summarizeVehicle(index, 'V-1', p, null, T, 2500)
  assert.equal(row(withDelay, '표시 지연').value, '2.5초')
  const labels = withDelay.rows.map((r) => r.label)
  assert.equal(labels.indexOf('표시 지연'), labels.indexOf('마지막 로그 수신') + 1, '마지막 로그 수신 바로 뒤')
  assert.equal(summarizeVehicle(index, 'V-1', p, null, T).rows.some((r) => r.label === '표시 지연'), false, '생략하면 행 없음')
  assert.equal(row(summarizeVehicle(index, 'V-9', undefined, null, T, Number.NaN), '표시 지연').value, '추정 중', '위치 없는 차량도 표시')
})

console.log(`\n${passed}개 통과`)
