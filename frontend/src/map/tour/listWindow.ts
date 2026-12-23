// DSH-531 3D 견학 기기 목록 드롭다운: 보이는 줄만 그리는 범위 계산(순수 모듈 — Node 시험 scripts/check-tour-list.ts 가 쓴다).
// 굴린 자리(scrollTop)를 그대로 상태로 두면 스크롤 이벤트마다(굴리는 동안 화면 프레임마다) 목록을 다시 그린다. 굴린 자리를 BLOCK 줄 묶음
// 번호로 바꿔 상태로 두면 묶음이 바뀔 때만(BLOCK × ROW_H px 마다) 다시 그린다 — 같은 값을 넣으면 React 가 다시 그리지 않는다.

/** 한 줄 높이(px) — CSS .tour-search-list li 와 같게 */
export const ROW_H = 30
/** 목록 칸 최대 높이(px) — CSS .tour-search-list max-height 와 같게 */
export const VIEW_H = 320
/** 그릴 범위를 이 줄 수만큼씩 옮긴다 */
export const BLOCK = 8
/** 범위 앞뒤 여유 줄 */
export const OVERSCAN = 4

/** 굴린 자리(px) → 묶음 번호 */
export function blockAt(scrollTop: number): number {
  return Math.max(0, Math.floor(scrollTop / (ROW_H * BLOCK)))
}

/** 묶음 번호 → 그릴 줄 [first, last). 그 묶음 안 어느 굴린 자리에서도 보이는 줄(+ 앞뒤 OVERSCAN 줄)이 다 들어간다 */
export function rowsOf(block: number, count: number): { first: number; last: number } {
  const first = Math.min(count, Math.max(0, block * BLOCK - OVERSCAN))
  const last = Math.min(count, (block + 1) * BLOCK + Math.ceil(VIEW_H / ROW_H) + OVERSCAN)
  return { first, last }
}
