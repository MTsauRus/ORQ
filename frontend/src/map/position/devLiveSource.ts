// DSH-514 개발 서버 전용 가짜 실시간 출처. 실제 서버 실시간 API가 생기기 전에 전체 관제 2D · 3D에서 차량이 움직이는 것을 확인하려고
// 지금 맵(실제 맵 포함) 위에 가짜 서버(liveMock.ts)를 돌리고 0.2초마다 Delta를 보낸다. 차량 · 이벤트는 모두 지어낸 것이다.
// useLiveVehicles가 개발 서버 + VITE_LIVE_MOCK=1일 때만 이 파일을 불러온다 — 운영 빌드 · 설정 없는 개발 서버에는 가상 차량이 없다.
//   VITE_LIVE_MOCK=1 [VITE_LIVE_MOCK_VEHICLES=200] [VITE_LIVE_MOCK_LOGS=1] npm run dev
import { MockLiveServer, MockTransport, TICK_MS } from './liveMock.ts'
import { getSelectedLiveVehicle, type LiveSource } from './liveSession.ts'

const count = Math.max(1, Math.min(5000, Number(import.meta.env.VITE_LIVE_MOCK_VEHICLES) || 200))

// 가짜 차량 ID(OHT-0001 …)는 지어낸 것이라 같은 문자열의 저장 로그와 이어 붙이지 않는다.
// 로그 영역 화면을 개발 중에 확인할 때만 VITE_LIVE_MOCK_LOGS=1로 연결한다(화면에 '개발용 연결'로 표시)
const logsLinked = import.meta.env.VITE_LIVE_MOCK_LOGS === '1'

export const devLiveSource: LiveSource = {
  key: `dev-mock:${count}`,
  mock: true,
  logsLinked,
  create(index) {
    const server = new MockLiveServer(index, count, 1, `dev-mock-${Date.now()}`)
    server.keepLog = false
    // 서버 시각을 지금 시각에 맞춰 돌린다(받는 쪽의 서버 시각 추정 · 무수신 판단이 실제 시간과 맞게).
    // 타이머가 늦게 불리면(백그라운드 탭 등) 밀린 틱을 한꺼번에 돌려 따라잡는다(한 번에 최대 50틱)
    server.now = Date.now() - 10 * TICK_MS
    const transport = new MockTransport(server)
    const catchUp = () => {
      for (let i = 0; i < 50 && server.now + TICK_MS <= Date.now(); i++) transport.tick()
    }
    catchUp()
    const timer = window.setInterval(catchUp, TICK_MS)
    // 개발자 도구에서 끊김 · 재연결을 흉내 내고(__liveMock.transport.disconnect(), .mute = true) 선택 차량을 볼 수 있게
    ;(globalThis as { __liveMock?: unknown }).__liveMock = { server, transport, selected: getSelectedLiveVehicle }
    return {
      transport,
      dispose() {
        window.clearInterval(timer)
        delete (globalThis as { __liveMock?: unknown }).__liveMock
      },
    }
  },
}
