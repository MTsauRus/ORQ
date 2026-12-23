// DSH-520 로그 조회 장비 입력의 순수 규칙(화면과 분리 — Node 시험 scripts/check-device-id.ts). 런타임 import 없음.
// 번호만 입력해도 장비 ID로 바꾸고(5 → OHT-0005), 드롭다운에 보일 장비를 입력 글자로 거른다. 서버는 정확히 같은 ID만 찾는다.

export const DEVICE_PREFIX = 'OHT-'
const DEVICE_DIGITS = 4
/** 숫자만, 또는 OHT 접두어(하이픈 생략 가능) + 숫자 */
const NUMBER_INPUT = /^(?:oht-?)?(\d+)$/i
const TRAILING_NUMBER = /(\d+)$/

const collator = new Intl.Collator(undefined, { numeric: true, sensitivity: 'base' })
const stripZeros = (digits: string) => digits.replace(/^0+(?=\d)/, '')

/** 장비 ID를 번호 순으로(OHT-0002 < OHT-0010). 원본 배열은 바꾸지 않는다. */
export function sortDeviceIds(ids: readonly string[]): string[] {
  return [...ids].sort(collator.compare)
}

/**
 * 입력 → 조회에 쓸 장비 ID. 빈칸은 ''(전체 장비). known은 아는 장비 ID(아직 없으면 []).
 * 1) 목록에 대소문자만 다른 ID가 있으면 그 ID  2) 번호 입력은 OHT-0005, 목록에 없고 끝 번호가 같은 장비가 하나뿐이면 그 장비
 * 3) 그 밖에는 입력 그대로(앞뒤 공백만 뺌).
 */
export function resolveDeviceId(input: string, known: readonly string[]): string {
  const text = input.trim()
  if (!text) return ''
  const lower = text.toLowerCase()
  const same = known.find((id) => id.toLowerCase() === lower)
  if (same) return same
  const m = NUMBER_INPUT.exec(text)
  if (!m) return text
  const digits = stripZeros(m[1])
  const padded = `${DEVICE_PREFIX}${digits.padStart(DEVICE_DIGITS, '0')}`
  const exact = known.find((id) => id.toUpperCase() === padded)
  if (exact) return exact
  const sameNumber = known.filter((id) => {
    const n = TRAILING_NUMBER.exec(id)
    return n !== null && stripZeros(n[1]) === digits
  })
  return sameNumber.length === 1 ? sameNumber[0] : padded
}

export interface DeviceMatch {
  /** 보일 장비(앞 max개) */
  ids: string[]
  /** 맞는 장비 전체 수 */
  total: number
}

/** 드롭다운에 보일 장비. query가 비면 전체, 아니면 query를 포함하는 ID(대소문자 무시)이고 번호 변환 결과가 목록에 있으면 맨 앞. */
export function matchDevices(known: readonly string[], query: string, max: number): DeviceMatch {
  const text = query.trim().toLowerCase()
  if (!text) return { ids: known.slice(0, max), total: known.length }
  const resolved = resolveDeviceId(query, known)
  const hit = known.includes(resolved)
  const rest = known.filter((id) => id !== resolved && id.toLowerCase().includes(text))
  const ids = hit ? [resolved, ...rest] : rest
  return { ids: ids.slice(0, max), total: ids.length }
}
