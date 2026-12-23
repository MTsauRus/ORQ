// DSH-514 레일 그래프 구조 검사. 인자로 준 RailMap JSON(예: 로컬에서 받은 /api/v1/map 응답)을 검사해 항목별 PASS/WARN/FAIL과 건수만 출력한다.
// 인자가 없으면 계약 파일(지어낸 맵)을 검사하고 기대 결과와 비교한다(npm run test:map).
// 실제 맵 응답 파일은 레포 밖에 두고, 출력에도 이름 · 좌표가 나오지 않는다.
//   node scripts/check-map-graph.ts /tmp/real-map.json
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'

import { analyzeRailGraph } from '../src/map/graph.ts'
import { parseRailMap } from '../src/map/validate.ts'

const CONTRACT = new URL('../../backend/src/test/resources/map/rail-map-contract.json', import.meta.url)
const file = process.argv[2]
const map = parseRailMap(JSON.parse(readFileSync(file ?? CONTRACT, 'utf8')))
const report = analyzeRailGraph(map)

for (const c of report.checks) console.log(`${c.status.padEnd(4)} ${c.title} — ${c.detail}`)

if (!file) {
  // 지어낸 맵: 사각형 순환 + 대각선(A→C). 모두 이어져 있고 막다른 곳이 없다. 베이 INTER는 Bay 시트에 없고 ZCU Z3은 노드가 없다.
  const status = Object.fromEntries(report.checks.map((c) => [c.id, c.status]))
  assert.deepEqual(status, {
    components: 'PASS',
    isolated: 'PASS',
    reachability: 'PASS',
    'dead-ends': 'PASS',
    'branch-merge': 'PASS',
    parallel: 'PASS',
    'self-loop': 'PASS',
    'bay-ref': 'WARN',
    'bay-shape': 'PASS',
    'zcu-ref': 'WARN',
    'zcu-shape': 'WARN',
  })
  assert.equal(report.parallelGroups, 0)
  console.log('\n계약 파일 그래프 검사: 기대 결과와 같음')
}
