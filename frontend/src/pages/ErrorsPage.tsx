import { useEffect, useEffectEvent } from 'react'
import LogsPage from './LogsPage'
import type { LogSearch } from './useLogSearch'

// DSH-522 오류 모아보기: 전체(또는 고른) 장비의 ERROR · FATAL 로그를 기간 안에서 최신순으로 모은다. '경고 포함'이면 WARN도.
// 서버 변경 없이 로그 조회와 같은 정상 POST 검색(STO-403)에 레벨 조건만 고정한다(반복 · 주기 숨김 끔, 기간 통계 안 부름).
// 검색 상태(q)는 App이 로그 조회와 따로 갖는다 — 메뉴를 오가도 두 화면의 조건 · 결과가 각자 남는다.
// 처음 열 때(아직 조회한 적 없을 때)만 최근 1시간 · 전체 장비로 바로 조회한다.
// 규칙 기반 이상 탐지(ALT-601~605) 결과는 별개 — 생기면 이 화면이나 알림에 붙인다.

export default function ErrorsPage({ q }: { q: LogSearch }) {
  // 훅이 App에 있어 이 화면을 떼어도 요청이 취소되지 않는다. 개발 모드(StrictMode)에서 효과가 두 번 돌면
  // 두 번째 요청이 첫 요청을 이어받는다.
  const start = useEffectEvent(() => {
    if (q.state.kind === 'idle') void q.search()
  })
  useEffect(() => start(), [])
  return <LogsPage q={q} mode="errors" />
}
