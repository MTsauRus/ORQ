// DSH-516 변환 규칙 공용 시험 데이터 — 프론트 normalizeRecord(normalize.ts)가 기준이고, 서버(Java LiveNormalizer)가 같은 파일을 통과한다.
// 파일: backend/src/test/resources/live/normalize-cases.json (합성 입력만 — 대외비 §0). 입력(grp · ev · data)은 이 파일에 손으로 적고,
// 기대값(expected = NormalizeResult 그대로)은 이 스크립트가 프론트 함수로 만든다.
//   node scripts/check-live-normalize-cases.ts           기대값과 프론트 함수 결과가 같은지 검사
//   node scripts/check-live-normalize-cases.ts --write   기대값을 프론트 함수 결과로 다시 쓴다(규칙이 바뀌었을 때만)
import assert from 'node:assert/strict'
import { readFileSync, writeFileSync } from 'node:fs'
import { fileURLToPath } from 'node:url'

import { normalizeRecord, type NormalizeResult, type RawRecord } from '../src/map/position/normalize.ts'

interface Case {
  name: string
  grp: string
  ev: string
  data: Record<string, unknown> | null
  expected?: NormalizeResult
}
interface File {
  note: string[]
  cases: Case[]
}

const path = fileURLToPath(new URL('../../backend/src/test/resources/live/normalize-cases.json', import.meta.url))
const write = process.argv.includes('--write')
const file = JSON.parse(readFileSync(path, 'utf8')) as File

let changed = 0
for (const c of file.cases) {
  const record: RawRecord = { vehicleId: 'OHT-0001', logType: 'SIDEA', time: '2030-01-01T00:00:00.000Z', grp: c.grp, ev: c.ev, data: c.data }
  const actual = normalizeRecord(record)
  if (write) {
    if (JSON.stringify(actual) !== JSON.stringify(c.expected)) changed++
    c.expected = actual
  } else {
    assert.deepEqual(actual, c.expected, `${c.name}: 프론트 결과가 파일의 기대값과 다름`)
  }
}
const names = new Set(file.cases.map((c) => c.name))
assert.equal(names.size, file.cases.length, 'name이 겹침')

if (write) {
  writeFileSync(path, JSON.stringify(file, null, 2) + '\n')
  console.log(`기대값 ${file.cases.length}개 기록(바뀐 것 ${changed}개): ${path}`)
} else {
  console.log(`ok - 변환 규칙 공용 시험 데이터 ${file.cases.length}개 프론트 통과`)
}
