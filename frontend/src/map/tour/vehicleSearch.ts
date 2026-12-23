// DSH-531 3D 견학: 기기 번호 접두사 검색(검색창 목록). 순수 모듈(Node 시험 가능).
// 대소문자 없이 ID 앞부분이 같으면 맞음('oht-00' → OHT-0001 …). 숫자만 치면 ID 의 숫자 부분 앞부분으로도 맞춘다('12' → OHT-0012 · OHT-0120 · OHT-1200,
// 앞 0 은 무시). 결과는 번호 순, 정확히 같은 ID 가 있으면 맨 위.

const byNumber = (a: string, b: string) => a.localeCompare(b, undefined, { numeric: true })

/** ID 끝의 숫자 부분(앞 0 뺌). 없으면 null */
function numberPart(id: string): string | null {
  const m = /(\d+)$/.exec(id)
  if (!m) return null
  return m[1].replace(/^0+(?=\d)/, '')
}

export function searchIds(ids: Iterable<string>, query: string, limit = 30): string[] {
  const q = query.trim().toUpperCase()
  if (!q) return []
  const digits = /^\d+$/.test(q) ? q.replace(/^0+(?=\d)/, '') : null
  const out: string[] = []
  const seen = new Set<string>()
  for (const id of ids) {
    if (seen.has(id)) continue
    seen.add(id)
    const up = id.toUpperCase()
    if (up.startsWith(q) || (digits !== null && (numberPart(id)?.startsWith(digits) ?? false))) out.push(id)
  }
  out.sort((a, b) => (a.toUpperCase() === q ? -1 : b.toUpperCase() === q ? 1 : byNumber(a, b)))
  return out.slice(0, limit)
}
