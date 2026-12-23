// 레일 그래프 구조 검사(DSH-514). parseRailMap이 이미 보는 것(번호 중복 · 끊긴 참조)은 다시 보지 않고,
// 연결 요소 · 방향 도달성 · 막다른 노드 · 분기/합류 · 중복 링크 · 베이/ZCU 관계를 본다.
// 결과에는 건수만 담는다(노드 이름 · 좌표 · 연결 목록 없음 — 대외비). 운영상 의도일 수 있는 구조는 FAIL이 아니라 WARN이다.
// 런타임 import 없음: frontend/scripts/check-map-graph.ts가 Node로 실행한다.
import type { RailMap } from './model.ts'

export type CheckStatus = 'PASS' | 'WARN' | 'FAIL'

export interface GraphCheck {
  id: string
  title: string
  status: CheckStatus
  /** 숫자 요약(값 · 이름 없음) */
  detail: string
}

export interface GraphReport {
  checks: GraphCheck[]
  /** 링크 양 끝 노드 쌍이 같은 링크 묶음 수. 0이 아니면 (출발, 도착) → 링크 찾기가 하나로 정해지지 않는다 */
  parallelGroups: number
}

/** 무방향 연결 요소. 반환: 노드 → 요소 번호, 요소별 크기(내림차순 정렬 전) */
function weakComponents(nodeIds: number[], adj: Map<number, number[]>): { comp: Map<number, number>; sizes: number[] } {
  const comp = new Map<number, number>()
  const sizes: number[] = []
  for (const start of nodeIds) {
    if (comp.has(start)) continue
    const c = sizes.length
    let size = 0
    const stack = [start]
    comp.set(start, c)
    while (stack.length) {
      const n = stack.pop()!
      size++
      for (const m of adj.get(n) ?? []) {
        if (!comp.has(m)) {
          comp.set(m, c)
          stack.push(m)
        }
      }
    }
    sizes.push(size)
  }
  return { comp, sizes }
}

/** 강한 연결 요소(Tarjan, 반복형 — 노드가 수천 개라 재귀 깊이를 피한다). */
function strongComponents(nodeIds: number[], out: Map<number, number[]>): Map<number, number> {
  const index = new Map<number, number>()
  const low = new Map<number, number>()
  const onStack = new Set<number>()
  const stack: number[] = []
  const scc = new Map<number, number>()
  let counter = 0
  let sccCount = 0
  for (const root of nodeIds) {
    if (index.has(root)) continue
    const work: { n: number; i: number }[] = [{ n: root, i: 0 }]
    index.set(root, counter)
    low.set(root, counter++)
    stack.push(root)
    onStack.add(root)
    while (work.length) {
      const top = work[work.length - 1]
      const next = out.get(top.n) ?? []
      if (top.i < next.length) {
        const m = next[top.i++]
        if (!index.has(m)) {
          index.set(m, counter)
          low.set(m, counter++)
          stack.push(m)
          onStack.add(m)
          work.push({ n: m, i: 0 })
        } else if (onStack.has(m)) {
          low.set(top.n, Math.min(low.get(top.n)!, index.get(m)!))
        }
      } else {
        work.pop()
        if (work.length) {
          const parent = work[work.length - 1].n
          low.set(parent, Math.min(low.get(parent)!, low.get(top.n)!))
        }
        if (low.get(top.n) === index.get(top.n)) {
          let m: number
          do {
            m = stack.pop()!
            onStack.delete(m)
            scc.set(m, sccCount)
          } while (m !== top.n)
          sccCount++
        }
      }
    }
  }
  return scc
}

function check(id: string, title: string, status: CheckStatus, detail: string): GraphCheck {
  return { id, title, status, detail }
}

export function analyzeRailGraph(map: RailMap): GraphReport {
  const nodeIds = map.nodes.map((n) => n.id)
  const out = new Map<number, number[]>()
  const inn = new Map<number, number[]>()
  const undirected = new Map<number, number[]>()
  const pairCount = new Map<string, number>()
  let selfLoops = 0
  for (const l of map.links) {
    if (l.from === l.to) selfLoops++
    ;(out.get(l.from) ?? out.set(l.from, []).get(l.from)!).push(l.to)
    ;(inn.get(l.to) ?? inn.set(l.to, []).get(l.to)!).push(l.from)
    ;(undirected.get(l.from) ?? undirected.set(l.from, []).get(l.from)!).push(l.to)
    ;(undirected.get(l.to) ?? undirected.set(l.to, []).get(l.to)!).push(l.from)
    const k = `${l.from}>${l.to}`
    pairCount.set(k, (pairCount.get(k) ?? 0) + 1)
  }
  const checks: GraphCheck[] = []

  // 1. 연결 요소 · 고립
  const { comp, sizes } = weakComponents(nodeIds, undirected)
  const mainComp = sizes.indexOf(Math.max(...sizes))
  const isolatedNodes = nodeIds.filter((n) => (undirected.get(n) ?? []).length === 0).length
  const linksOutsideMain = map.links.filter((l) => comp.get(l.from) !== mainComp).length
  checks.push(
    check('components', '연결 요소(무방향)', sizes.length === 1 ? 'PASS' : 'WARN',
      `요소 ${sizes.length}개, 가장 큰 요소 노드 ${sizes[mainComp]}/${nodeIds.length}`),
    check('isolated', '고립 노드 · 고립 링크', isolatedNodes === 0 && linksOutsideMain === 0 ? 'PASS' : 'WARN',
      `링크 없는 노드 ${isolatedNodes}개, 주 요소 밖 링크 ${linksOutsideMain}개`),
  )

  // 2. 방향 도달성
  const scc = strongComponents(nodeIds, out)
  const sccSizes = new Map<number, number>()
  for (const c of scc.values()) sccSizes.set(c, (sccSizes.get(c) ?? 0) + 1)
  const mainScc = [...sccSizes.entries()].reduce((a, b) => (b[1] > a[1] ? b : a))[0]
  const outsideScc = nodeIds.filter((n) => scc.get(n) !== mainScc).length
  const sinks = nodeIds.filter((n) => (out.get(n) ?? []).length === 0 && (inn.get(n) ?? []).length > 0).length
  const sources = nodeIds.filter((n) => (inn.get(n) ?? []).length === 0 && (out.get(n) ?? []).length > 0).length
  checks.push(
    check('reachability', '방향 도달성(서로 오갈 수 있는 묶음)', outsideScc === 0 ? 'PASS' : 'WARN',
      `강한 연결 요소 ${sccSizes.size}개, 가장 큰 묶음 노드 ${sccSizes.get(mainScc)}/${nodeIds.length}, 묶음 밖 노드 ${outsideScc}개`),
    check('dead-ends', '막다른 노드(들어오기만 · 나가기만)', sinks + sources === 0 ? 'PASS' : 'WARN',
      `나가는 링크 없음 ${sinks}개, 들어오는 링크 없음 ${sources}개`),
  )

  // 3. 분기 · 합류
  const outDeg = nodeIds.map((n) => (out.get(n) ?? []).length)
  const inDeg = nodeIds.map((n) => (inn.get(n) ?? []).length)
  const branches = outDeg.filter((d) => d >= 2).length
  const merges = inDeg.filter((d) => d >= 2).length
  const wide = outDeg.filter((d) => d > 2).length + inDeg.filter((d) => d > 2).length
  const both = nodeIds.filter((_, i) => outDeg[i] >= 2 && inDeg[i] >= 2).length
  checks.push(
    check('branch-merge', '분기 · 합류', wide === 0 ? 'PASS' : 'WARN',
      `분기 노드 ${branches}개, 합류 노드 ${merges}개, 분기이면서 합류 ${both}개, 3갈래 이상 ${wide}개`),
  )

  // 4. 같은 노드 쌍 · 자기 순환
  const parallelGroups = [...pairCount.values()].filter((c) => c > 1).length
  const reversePairs = [...pairCount.keys()].filter((k) => {
    const [a, b] = k.split('>')
    return a < b && pairCount.has(`${b}>${a}`)
  }).length
  checks.push(
    check('parallel', '같은 노드 쌍을 잇는 복수 링크', parallelGroups === 0 ? 'PASS' : 'WARN',
      `같은 방향 중복 ${parallelGroups}쌍, 양방향(서로 반대) ${reversePairs}쌍`),
    check('self-loop', '자기 자신으로 가는 링크', selfLoops === 0 ? 'PASS' : 'FAIL', `${selfLoops}개`),
  )

  // 5. 베이
  const bayIds = new Set(map.bays.map((b) => b.id))
  const noBay = map.links.filter((l) => l.bay === null).length
  const unknownBay = map.bays.filter((b) => b.kind === 'unknown').length
  const badNeighbor = map.bays.reduce((s, b) => s + b.neighbors.filter((n) => !bayIds.has(n)).length, 0)
  const asymmetric = map.bays.reduce(
    (s, b) => s + b.neighbors.filter((n) => bayIds.has(n) && !map.bays.find((x) => x.id === n)!.neighbors.includes(b.id)).length,
    0,
  )
  const emptyBays = map.bays.filter((b) => b.bounds === null).length
  checks.push(
    check('bay-ref', '베이 참조', badNeighbor === 0 && unknownBay === 0 && noBay === 0 ? 'PASS' : 'WARN',
      `베이 없는 링크 ${noBay}개, Bay 시트에 없던 베이 ${unknownBay}개, 없는 이웃 참조 ${badNeighbor}건`),
    check('bay-shape', '베이 이웃 대칭 · 레일 없는 베이', asymmetric === 0 && emptyBays === 0 ? 'PASS' : 'WARN',
      `한쪽만 이웃으로 적은 관계 ${asymmetric}건, 레일 없는 베이 ${emptyBays}개`),
  )

  // 6. ZCU
  const emptyZcu = map.zcus.filter((z) => z.nodes.length === 0).length
  const noStop = map.zcus.filter((z) => z.nodes.length > 0 && z.stopNodes.length === 0).length
  const noReset = map.zcus.filter((z) => z.nodes.length > 0 && z.resetNodes.length === 0).length
  // 한 ZCU의 노드가 레일로 서로 이어져 있는지(구간 노드만으로 만든 무방향 그래프)
  let splitZcu = 0
  for (const z of map.zcus) {
    if (z.nodes.length < 2) continue
    const members = new Set(z.nodes)
    const sub = new Map<number, number[]>()
    for (const n of z.nodes) sub.set(n, (undirected.get(n) ?? []).filter((m) => members.has(m)))
    if (weakComponents(z.nodes, sub).sizes.length > 1) splitZcu++
  }
  const zcuWarn = map.warnings.filter((w) => w.code.startsWith('ZCU')).reduce((s, w) => s + w.count, 0)
  checks.push(
    check('zcu-ref', 'ZCU 참조', emptyZcu === 0 && zcuWarn === 0 ? 'PASS' : 'WARN',
      `노드 없는 ZCU ${emptyZcu}개, 변환 경고(ZCU) ${zcuWarn}건`),
    check('zcu-shape', 'ZCU 구성(진입 대기 · 해제 노드, 구간 연결)', noStop === 0 && noReset === 0 && splitZcu === 0 ? 'PASS' : 'WARN',
      `대기 노드 없는 ZCU ${noStop}개, 해제 노드 없는 ZCU ${noReset}개, 레일로 이어지지 않은 ZCU ${splitZcu}개`),
  )

  return { checks, parallelGroups }
}
