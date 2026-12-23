// 실제 로그의 이벤트 · 필드 · 값 · 로그 종류(로거) 이름 ↔ 코드가 쓰는 샘플 이름. 저장소의 표(names.json)는 비어 있어 샘플 이름 그대로 읽는다.
// 실제 표는 추적하지 않는 data/schema/names.json 이다 — 브라우저 빌드는 vite.config.ts 가 바꿔 끼우고, Node 도구는 setNames 로 넘긴다.
import sample from '#schema/names.json' with { type: 'json' }

export interface NameTable {
  /** 'GRP/샘플 이름' → 'GRP/실제 이름' */
  events?: Record<string, string>
  fields?: Record<string, string>
  values?: Record<string, string>
  /** 로그 종류(log_type, 로거) 샘플 이름 → 실제 이름 */
  loggers?: Record<string, string>
}

let events: Record<string, string> = {}
let fields: Record<string, string> = {}
let values: Record<string, string> = {}
let loggers: Record<string, string> = {}
let sampleNames = new Map<string, string>()

export function setNames(table: NameTable): void {
  events = table.events ?? {}
  fields = table.fields ?? {}
  values = table.values ?? {}
  loggers = table.loggers ?? {}
  sampleNames = new Map(Object.entries(events).map(([key, real]) => [real, key.slice(key.indexOf('/') + 1)]))
}
setNames(sample)

/** 로그의 grp · ev → 코드가 쓰는 ev 이름 */
export function eventName(grp: string, ev: string): string {
  return sampleNames.get(`${grp}/${ev}`) ?? ev
}

/** 코드의 'GRP/EV' → 로그에 실제로 적히는 ev 이름(원문을 해석 전에 거를 때) */
export function logEventName(key: string): string {
  const real = events[key] ?? key
  return real.slice(real.indexOf('/') + 1)
}

export function logField(name: string): string {
  return fields[name] ?? name
}

export function logValue(name: string): string {
  return values[name] ?? name
}

/** 코드의 샘플 로그 종류(로거) 이름 → 로그에 실제로 적히는 이름(조회 조건 · 필터에 쓸 때) */
export function logLogger(name: string): string {
  return loggers[name] ?? name
}
