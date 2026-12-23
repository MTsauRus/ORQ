// grp/ev 코드 → 화면 표시용 한글 이름. 원본 코드값은 바꾸지 않고 표시에만 쓴다.
// 표에 없는 코드는 코드 그대로 보여 준다. 저장소의 표(schema/event-labels.json)는 지어낸 샘플이다.
import labels from '#schema/event-labels.json' with { type: 'json' }

const EVENT_LABELS: Readonly<Record<string, string>> = labels

/** DSH-526: 이벤트 유형 고르기용 목록(`grp/ev` 코드 · 한글 이름, 표 순서 그대로) */
export function eventTypes(): readonly { code: string; label: string }[] {
  return Object.entries(EVENT_LABELS).map(([code, label]) => ({ code, label }))
}

/** 표에 있으면 한글 이름, 없으면 null. 코드값 자체는 호출한 쪽이 그대로 함께 보여 준다. */
export function eventLabel(group: string, name: string): string | null {
  return EVENT_LABELS[`${group}/${name}`] ?? null
}
