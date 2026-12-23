// DSH-514 맵 API 계약 검사: 백엔드 테스트가 실제 응답과 비교하는 계약 파일(지어낸 맵)을 프론트 검증기 · 색인으로 읽는다.
// 백엔드 응답 모양이 바뀌면 MapControllerTest가, 프론트 타입 · 검증이 어긋나면 이 스크립트가 실패한다.
// 실행: npm run test:map  (Node 22.18+ 타입 제거 실행. 테스트 러너 의존성 없이 돈다)
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'

import { indexRailMap, linkKey, pointOnLink } from '../src/map/railMapIndex.ts'
import { MapContractError, parseRailMap } from '../src/map/validate.ts'

const CONTRACT = new URL('../../backend/src/test/resources/map/rail-map-contract.json', import.meta.url)
const raw: unknown = JSON.parse(readFileSync(CONTRACT, 'utf8'))
let passed = 0

function check(name: string, fn: () => void) {
  fn()
  passed++
  console.log(`ok - ${name}`)
}

function mutated(edit: (o: Record<string, any>) => void): unknown {
  const copy = structuredClone(raw) as Record<string, any>
  edit(copy)
  return copy
}

function rejects(name: string, edit: (o: Record<string, any>) => void, path: string) {
  check(`거부: ${name}`, () => {
    assert.throws(() => parseRailMap(mutated(edit)), (e: unknown) => e instanceof MapContractError && e.path === path)
  })
}

const map = parseRailMap(raw)
const index = indexRailMap(map)

check('계약 파일이 검증을 통과하고 단위 · 버전이 맞다', () => {
  assert.equal(map.schemaVersion, 1)
  assert.equal(map.unit, 'mm')
  assert.equal(map.source.converter, 'smat2022@2')
  assert.equal(map.nodes.length, 4)
  assert.equal(map.links.length, 5)
  assert.equal(map.ports.length, 4)
})

check('노드 · 링크 번호로 찾고, 출발 → 도착 노드로 링크를 찾는다', () => {
  assert.equal(index.nodeById.get(1)?.name, 'n_A')
  assert.equal(index.linkById.get(300002)?.curve, true)
  assert.equal(index.linkByEnds.get(linkKey(2, 3))?.id, 300002)
  assert.deepEqual(index.linksFrom.get(1)?.map((l) => l.id), [300001, 300005])
  assert.deepEqual(index.linksTo.get(3)?.map((l) => l.id), [300002, 300005])
  assert.deepEqual(index.portsByLink.get(300001)?.map((p) => p.id), ['P1', 'P2'])
  assert.deepEqual(index.zcuById.get('Z1')?.stopNodes, [1])
})

check('포트 좌표가 프론트 계산(pointOnLink)과 같고, 추정 여부도 같다', () => {
  for (const p of map.ports) {
    const pt = pointOnLink(index, p.link, p.distance)
    assert.ok(pt)
    assert.ok(Math.abs(pt.x - p.x) < 1e-6 && Math.abs(pt.y - p.y) < 1e-6, p.id)
    assert.equal(pt.estimated, p.estimated, p.id)
  }
})

// 백엔드(Math.rint)와 같은 짝수 반올림. JS Math.round는 .5를 올린다.
function roundHalfEven(v: number): number {
  const f = Math.floor(v)
  const d = v - f
  return d > 0.5 || (d === 0.5 && f % 2 !== 0) ? f + 1 : f
}

check('링크 길이는 노드 좌표 직선 거리의 짝수 반올림(mm, 최소 1)', () => {
  assert.equal(roundHalfEven(2.5), 2)
  assert.equal(roundHalfEven(3.5), 4)
  for (const l of map.links) {
    const a = index.nodeById.get(l.from)!
    const b = index.nodeById.get(l.to)!
    assert.equal(l.length, Math.max(1, roundHalfEven(Math.hypot(b.x - a.x, b.y - a.y))))
  }
})

rejects('스키마 버전이 다름', (o) => (o.schemaVersion = 2), '$.schemaVersion')
rejects('단위가 mm가 아님', (o) => (o.unit = 'm'), '$.unit')
rejects('링크가 없는 노드를 가리킴', (o) => (o.links[1].to = 99), '$.links[1].to')
rejects('포트가 없는 링크를 가리킴', (o) => (o.ports[0].link = 1), '$.ports[0].link')
rejects('ZCU가 없는 노드를 가리킴', (o) => (o.zcus[0].stopNodes = [42]), '$.zcus[0].stopNodes[0]')
rejects('링크 번호 중복', (o) => (o.links[4].id = o.links[0].id), '$.links[4].id')
rejects('좌표가 숫자가 아님', (o) => (o.nodes[0].x = '0'), '$.nodes[0].x')
rejects('포트 추정 표시가 basis와 다름', (o) => (o.ports[2].estimated = false), '$.ports[2].estimated')
rejects('노드 목록 없음', (o) => delete o.nodes, '$.nodes')
rejects('경계의 최소가 최대보다 큼', (o) => (o.bounds.minX = 1e9), '$.bounds')

console.log(`\n${passed}개 통과`)
