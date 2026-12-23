# DSH-514 실시간 위치 공통 검증 데이터(F1) — 요약

> 자동 생성(`node scripts/check-live-contract-vectors.ts --write`) — 직접 고치지 말 것. 원본: `scripts/live-contract/cases.ts` · `toWire.ts`, 데이터: `live-contract-vectors.json`.

- **모든 값은 지어낸 것**이다(실제 로그 · 실제 맵 아님). 로그 줄 필드 이름만 Kafka `oht.logs.v1` 메시지(`log_type` · `event_group` · `event_name` · `data`)를 따른다.
- 시각: T0 = 2030-01-01T00:00:00.000Z, `t`는 T0 기준 ms. 차량 `OHT-T001`. 맵: 시험용 고리 맵 — 노드 1 ~ 30, 링크 i → i+1 1,000 mm(링크 id = 출발 노드), 분기 1 · 11 · 21에서 지름길 1 → 6(31) · 11 → 16(32) · 21 → 26(33), 각 4,000 mm.
- 기준 계약: 기준 계약 v0.2(docs/impl/DSH-514_실제_레일_맵/live-api-contract-proposal.md). D1 · D3 · D4 · D5는 v0.3 검토 초안(live-api-contract-v0.3-draft.md) — 합의 전.
- ✅ **계약** = 입력 줄마다 서버가 보내야 할 계약 이벤트 · Snapshot(서버 · 프론트 합의 대상). ⚠ **위험 예시** = 서버가 만들면 안 되는 출력과 그때의 프론트 동작. **프론트 실측** = 지금 프론트 계산기 · 수신 모듈 결과(참고 · 회귀용).
- 🔶 **협의 필요** 표시는 서버 담당자 결정 전인 항목이다(D1 · D3).

**계약상 기대가 전제하는 변환 기준선** — 서버가 아래 선택을 바꾸면(줄이기 · 정렬 대기) 이벤트 수 · seq가 달라지므로 그 기대는 따로 만든다

- `reduction`: 끔 — v0.2 §6-5의 줄이기(반복 대기 줄이기 · heard 합치기 · 상태 송신 변경 시에만)를 적용하지 않는다
- `ordering`: v0.2 §6-4 (a) — 받은 순서대로 seq를 매긴다(정렬 대기 없음)
- `d3`: v0.3 초안 D3(🔶 합의 전) — 같은 노드 허가 뒤, 그 허가보다 이르거나 같은 시각의 대기(재전송 · 정렬 지연)는 보내지 않는다

## C01. 정상 직선 이동

**불변조건**

- 상태 송신(next ≠ cur, 0 ≤ remain ≤ 링크 길이)은 링크 위 자리(offset = 길이 − remain)
- 마지막 관측 뒤 최대 2초까지만 예측해 민다(프론트 설정)

✅ **계약** — 링크 3 위 1 m/s

| 입력 줄(t) | 계약상 기대 |
|---|---|
| t0 SIDEA COM/UNIT_REPORT {"at_point":3,"ahead_point":4,"gap_mm":600,"vel":1000,"goal_point":null} | seq 1 `status` {"curNode":3,"nextNode":4,"remainMm":600,"speedMmS":1000,"destNode":null} |

프론트 실측: 넣은 결과 status#1:accepted / 위치 t0: 링크 3 · 400 mm · observed · moving · t300: 링크 3 · 700 mm · estimated · moving · t3000: 링크 5 · 400 mm · estimated · moving · 예측 상한

근거: normalize.ts normalizeRecord COM/UNIT_REPORT · live.ts placeOf · compute · advance (maxExtrapolationMs 2,000)

## C02. 분기점 통과 — 근거 없음 · 주행 명령 · 경로

**불변조건**

- 노드 위 다음 링크는 주행 명령 · 경로로만 고른다(상태 송신의 next가 아님)
- 분기에서 근거가 없으면 고르지 않고 노드에서 멈춘다(ambiguous)
- 주행 명령 · 경로는 그 분기에 닿기 전에 보낸다(상태 송신보다 늦게 내보내지 않는다)

✅ **계약** — 근거 없음

| 입력 줄(t) | 계약상 기대 |
|---|---|
| t0 SIDEA COM/UNIT_REPORT {"at_point":10,"ahead_point":11,"gap_mm":200,"vel":1000,"goal_point":null} | seq 1 `status` {"curNode":10,"nextNode":11,"remainMm":200,"speedMmS":1000,"destNode":null} |

프론트 실측: 넣은 결과 status#1:accepted / 위치 t1000: 노드 11 · estimated · moving · ambiguous

✅ **계약** — 주행 명령 11 → 16

| 입력 줄(t) | 계약상 기대 |
|---|---|
| t-500 SIDEB MOT/MOVE_ORDER {"src_point":11,"dst_point":16,"halt_point":20} | seq 1 `go` {"fromNode":11,"toNode":16,"stopNode":20} |
| t0 SIDEA COM/UNIT_REPORT {"at_point":10,"ahead_point":11,"gap_mm":200,"vel":1000,"goal_point":null} | seq 2 `status` {"curNode":10,"nextNode":11,"remainMm":200,"speedMmS":1000,"destNode":null} |

프론트 실측: 넣은 결과 go#1:accepted, status#2:accepted / 위치 t1000: 링크 32 · 800 mm · estimated · moving

✅ **계약** — 경로만 [10, 11, 16, 17]

| 입력 줄(t) | 계약상 기대 |
|---|---|
| t-500 SIDEA MOT/ROUTE_PLAN {"path":[10,11,16,17]} | seq 1 `path` {"nodes":[10,11,16,17]} |
| t0 SIDEA COM/UNIT_REPORT {"at_point":10,"ahead_point":11,"gap_mm":200,"vel":1000,"goal_point":null} | seq 2 `status` {"curNode":10,"nextNode":11,"remainMm":200,"speedMmS":1000,"destNode":null} |

프론트 실측: 넣은 결과 path#1:accepted, status#2:accepted / 위치 t1000: 링크 32 · 800 mm · estimated · moving

근거: live.ts nextLinkFrom (명령 → 경로 → 멈춤, commandValidMs 5분)

## C03. 분기 노드 도착 — 도착은 주행 명령을 지우지 않는다

**불변조건**

- 도착은 그 노드에서 정지
- 도착으로는 그 노드에서 나가는 주행 명령을 지우지 않는다 — 그 명령으로 다시 출발한다

✅ **계약** — 명령 11 → 16 · 노드 11 도착 · 남은 거리 없는 주행 상태 송신

| 입력 줄(t) | 계약상 기대 |
|---|---|
| t-200 SIDEB MOT/MOVE_ORDER {"src_point":11,"dst_point":16,"halt_point":null} | seq 1 `go` {"fromNode":11,"toNode":16,"stopNode":null} |
| t0 SIDEA MOT/REACHED {"node":11} | seq 2 `arrival` {"node":11} |
| t2000 SIDEA COM/UNIT_REPORT {"at_point":11,"ahead_point":16,"gap_mm":null,"vel":1000,"goal_point":null} | seq 3 `status` {"curNode":11,"nextNode":16,"remainMm":null,"speedMmS":1000,"destNode":null} |

프론트 실측: 넣은 결과 go#1:accepted, arrival#2:accepted, status#3:accepted / 위치 t2300: 링크 32 · 300 mm · estimated · moving

근거: live.ts observe (arrival → 정지, passed 없음) · live.ts nextLinkFrom

## C04. 분기 노드 출발 · 주행 명령 정리 기준(D1)

> 🔶 **협의 필요 D1**: Snapshot용 주행 명령을 지우는 기준을 "through.fromNode = X, 또는 상태 송신이 X에서 나가는 링크 위 자리(next ≠ cur = X, 0 ≤ remain ≤ 링크 길이)일 때만"으로 할 수 있는가 — v0.2의 "curNode = X이고 nextNode ≠ X"는 남은 거리가 없을 때 명령을 너무 일찍 지운다

**불변조건**

- 출발(남은 거리가 유효한 링크 위 상태 송신, 또는 through)은 그 출발 노드의 주행 명령을 지운다
- Snapshot으로 다시 세운 차량도 분기 근거를 잃지 않아야 한다

✅ **계약** — 링크 32로 출발하면 명령이 지워짐 — 3초 뒤 노드 11 위 상태 송신은 분기에서 멈춤

| 입력 줄(t) | 계약상 기대 |
|---|---|
| t-200 SIDEB MOT/MOVE_ORDER {"src_point":11,"dst_point":16,"halt_point":null} | seq 1 `go` {"fromNode":11,"toNode":16,"stopNode":null} |
| t0 SIDEA COM/UNIT_REPORT {"at_point":11,"ahead_point":16,"gap_mm":3900,"vel":1000,"goal_point":null} | seq 2 `status` {"curNode":11,"nextNode":16,"remainMm":3900,"speedMmS":1000,"destNode":null} |
| t3000 SIDEA COM/UNIT_REPORT {"at_point":11,"ahead_point":16,"gap_mm":null,"vel":1000,"goal_point":null} | seq 3 `status` {"curNode":11,"nextNode":16,"remainMm":null,"speedMmS":1000,"destNode":null} |

프론트 실측: 넣은 결과 go#1:accepted, status#2:accepted, status#3:accepted / 위치 t3500: 노드 11 · observed · moving · ambiguous

✅ **계약** — [계약 · D1 초안] 남은 거리 없는 주행 상태 송신(노드 11, next 16) — 명령을 남긴 Snapshot (규칙 v0.3-draft)

| 입력 줄(t) |
|---|
| t-300 SIDEB MOT/MOVE_ORDER {"src_point":11,"dst_point":16,"halt_point":null} |
| t0 SIDEA COM/UNIT_REPORT {"at_point":11,"ahead_point":16,"gap_mm":null,"vel":1000,"goal_point":null} |

기대 Snapshot 차량 events(차량 seq 2):

- seq 1 `go` {"fromNode":11,"toNode":16,"stopNode":null}
- seq 2 `status` {"curNode":11,"nextNode":16,"remainMm":null,"speedMmS":1000,"destNode":null}

프론트 실측(Snapshot으로 다시 세움): t1000: 링크 32 · 1000 mm · estimated · moving

⚠ **위험 예시(서버가 만들면 안 되는 출력 — 계약상 기대 아님)** — [위험 · v0.2 규칙] 같은 입력에서 명령을 지운 Snapshot (규칙 v0.2) — 위험: Snapshot으로 다시 세운 차량이 분기 노드에서 멈춘다

| 입력 줄(t) |
|---|
| t-300 SIDEB MOT/MOVE_ORDER {"src_point":11,"dst_point":16,"halt_point":null} |
| t0 SIDEA COM/UNIT_REPORT {"at_point":11,"ahead_point":16,"gap_mm":null,"vel":1000,"goal_point":null} |

이 규칙의 Snapshot 차량 events(차량 seq 2):

- seq 2 `status` {"curNode":11,"nextNode":16,"remainMm":null,"speedMmS":1000,"destNode":null}

프론트 실측(Snapshot으로 다시 세움): t1000: 노드 11 · observed · moving · ambiguous

근거: live.ts observe (passed = 링크 위 자리의 출발 노드 · through.from → 명령 삭제) · toWire.ts snapshotEventsOf · liveContract.ts snapshotVehicleEvents

## C05. 대기 시작

**불변조건**

- 대기 노드를 지나 예측하지 않는다
- 대기 노드에서 멈추면 상태는 waiting

✅ **계약** — 노드 14 통과 대기

| 입력 줄(t) | 계약상 기대 |
|---|---|
| t0 SIDEA COM/UNIT_REPORT {"at_point":13,"ahead_point":14,"gap_mm":500,"vel":1000,"goal_point":null} | seq 1 `status` {"curNode":13,"nextNode":14,"remainMm":500,"speedMmS":1000,"destNode":null} |
| t200 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 2 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |

프론트 실측: 넣은 결과 status#1:accepted, pass-wait#2:accepted / 위치 t300: 링크 13 · 800 mm · estimated · moving · t1500: 노드 14 · estimated · waiting · wait-node

근거: live.ts apply pass-wait · advance (wait-node) · compute (waiting)

## C06. 대기 유지(반복 대기 기록)

**불변조건**

- 허가 전까지 대기는 열려 있다(상태 waiting)
- 반복 기록을 줄이지 않은 기준선의 기대다 — 반복 전송 규칙은 v0.2 그대로(D2, F4에서 검증)

✅ **계약** — 0.1초마다 10번 + 정지 상태 송신

| 입력 줄(t) | 계약상 기대 |
|---|---|
| t0 SIDEA COM/UNIT_REPORT {"at_point":13,"ahead_point":14,"gap_mm":500,"vel":1000,"goal_point":null} | seq 1 `status` {"curNode":13,"nextNode":14,"remainMm":500,"speedMmS":1000,"destNode":null} |
| t200 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 2 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t300 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 3 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t400 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 4 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t500 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 5 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t600 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 6 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t700 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 7 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t800 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 8 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t900 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 9 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t1000 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 10 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t1100 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 11 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t1000 SIDEA COM/UNIT_REPORT {"at_point":13,"ahead_point":14,"gap_mm":200,"vel":0,"goal_point":null} | seq 12 `status` {"curNode":13,"nextNode":14,"remainMm":200,"speedMmS":0,"destNode":null} |

프론트 실측: 넣은 결과 status#1:accepted, pass-wait#2:accepted, pass-wait#3:accepted, pass-wait#4:accepted, pass-wait#5:accepted, pass-wait#6:accepted, pass-wait#7:accepted, pass-wait#8:accepted, pass-wait#9:accepted, pass-wait#10:accepted, pass-wait#11:accepted, status#12:accepted / 위치 t1100: 링크 13 · 800 mm · observed · waiting · t3000: 링크 13 · 800 mm · observed · waiting

✅ **계약** — [F4 참고 · 계약 변경 아님] 첫 대기 한 건만 — 차량이 대기 노드에 닿지 않은 동안은 반복 없이도 결과가 같다(실제 로그 500대: 허가 전 대기 노드 도달 0건). 반복을 줄일지는 F4에서 정한다

| 입력 줄(t) | 계약상 기대 |
|---|---|
| t0 SIDEA COM/UNIT_REPORT {"at_point":13,"ahead_point":14,"gap_mm":500,"vel":1000,"goal_point":null} | seq 1 `status` {"curNode":13,"nextNode":14,"remainMm":500,"speedMmS":1000,"destNode":null} |
| t200 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 2 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t1000 SIDEA COM/UNIT_REPORT {"at_point":13,"ahead_point":14,"gap_mm":200,"vel":0,"goal_point":null} | seq 3 `status` {"curNode":13,"nextNode":14,"remainMm":200,"speedMmS":0,"destNode":null} |

프론트 실측: 넣은 결과 status#1:accepted, pass-wait#2:accepted, status#3:accepted / 위치 t1100: 링크 13 · 800 mm · observed · waiting · t3000: 링크 13 · 800 mm · observed · waiting

근거: live.ts apply pass-wait (대기 시각 갱신) · observe (reached → 대기 닫음)

## C07. 대기 종료 · 허가 뒤 대기(D3)

> 🔶 **협의 필요 D3**: 같은 노드 허가 뒤 그 허가보다 이르거나 같은 시각의 대기(재전송 · 정렬 지연)를 서버가 걸러 줄 수 있는가. 허가를 마지막 대기보다 이른 시각으로 내보내는 경우(순서 바꿈)가 없도록 할 수 있는가

**불변조건**

- 허가로 대기가 닫히고 통과 뒤 정상 진행
- D3: 같은 노드 허가 뒤, 그 허가보다 이르거나 같은 시각의 대기(재전송 · 정렬 지연)는 보내지 않는다
- D3: 허가보다 늦은 시각의 같은 노드 대기는 새 대기로 보낸다(실제 로그: 허가 뒤 노드 통과 전 다시 대기 460건, 모두 허가보다 늦은 시각)
- 허가는 이미 보낸 같은 노드 마지막 대기보다 이른 시각이 아니어야 한다(실제 로그 0건 — 원본 순서대로 보내면 지켜짐)

✅ **계약** — 허가 → 출발 → 통과

| 입력 줄(t) | 계약상 기대 |
|---|---|
| t0 SIDEA COM/UNIT_REPORT {"at_point":13,"ahead_point":14,"gap_mm":500,"vel":1000,"goal_point":null} | seq 1 `status` {"curNode":13,"nextNode":14,"remainMm":500,"speedMmS":1000,"destNode":null} |
| t200 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 2 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t300 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 3 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t400 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 4 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t500 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 5 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t600 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 6 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t700 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 7 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t800 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 8 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t900 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 9 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t1000 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 10 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t1100 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 11 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t1000 SIDEA COM/UNIT_REPORT {"at_point":13,"ahead_point":14,"gap_mm":200,"vel":0,"goal_point":null} | seq 12 `status` {"curNode":13,"nextNode":14,"remainMm":200,"speedMmS":0,"destNode":null} |
| t1200 SIDEA MOT/GATE_CHECK {"gate":"approved","edge_id":13,"node":14,"held_ms":1000} | seq 13 `pass-ok` {"linkId":13,"node":14,"waitMs":1000} |
| t1300 SIDEA COM/UNIT_REPORT {"at_point":13,"ahead_point":14,"gap_mm":150,"vel":1000,"goal_point":null} | seq 14 `status` {"curNode":13,"nextNode":14,"remainMm":150,"speedMmS":1000,"destNode":null} |
| t1450 SIDEA MOT/GATE_CHECK {"gate":"through","edge_id":13,"src_point":13,"dst_point":14} | seq 15 `through` {"linkId":13,"fromNode":13,"toNode":14} |

프론트 실측: 넣은 결과 status#1:accepted, pass-wait#2:accepted, pass-wait#3:accepted, pass-wait#4:accepted, pass-wait#5:accepted, pass-wait#6:accepted, pass-wait#7:accepted, pass-wait#8:accepted, pass-wait#9:accepted, pass-wait#10:accepted, pass-wait#11:accepted, status#12:accepted, pass-ok#13:accepted, status#14:accepted, through#15:accepted / 위치 t1450: 노드 14 · observed · moving · t1600: 링크 14 · 150 mm · estimated · moving

✅ **계약** — [계약 · D3 초안] 허가(1,200) 뒤 늦게 도착한 옛 대기(1,150)는 보내지 않음

| 입력 줄(t) | 계약상 기대 |
|---|---|
| t0 SIDEA COM/UNIT_REPORT {"at_point":13,"ahead_point":14,"gap_mm":500,"vel":1000,"goal_point":null} | seq 1 `status` {"curNode":13,"nextNode":14,"remainMm":500,"speedMmS":1000,"destNode":null} |
| t200 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 2 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t300 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 3 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t400 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 4 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t500 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 5 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t600 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 6 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t700 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 7 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t800 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 8 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t900 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 9 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t1000 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 10 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t1100 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 11 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t1000 SIDEA COM/UNIT_REPORT {"at_point":13,"ahead_point":14,"gap_mm":200,"vel":0,"goal_point":null} | seq 12 `status` {"curNode":13,"nextNode":14,"remainMm":200,"speedMmS":0,"destNode":null} |
| t1200 SIDEA MOT/GATE_CHECK {"gate":"approved","edge_id":13,"node":14,"held_ms":1000} | seq 13 `pass-ok` {"linkId":13,"node":14,"waitMs":1000} |
| t1150 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | 보내지 않음(D3: 허가보다 이르거나 같은 시각의 같은 노드 대기) |
| t1300 SIDEA COM/UNIT_REPORT {"at_point":13,"ahead_point":14,"gap_mm":150,"vel":1000,"goal_point":null} | seq 14 `status` {"curNode":13,"nextNode":14,"remainMm":150,"speedMmS":1000,"destNode":null} |

프론트 실측: 넣은 결과 status#1:accepted, pass-wait#2:accepted, pass-wait#3:accepted, pass-wait#4:accepted, pass-wait#5:accepted, pass-wait#6:accepted, pass-wait#7:accepted, pass-wait#8:accepted, pass-wait#9:accepted, pass-wait#10:accepted, pass-wait#11:accepted, status#12:accepted, pass-ok#13:accepted, status#14:accepted / 위치 t1500: 링크 14 · 50 mm · estimated · moving

⚠ **위험 예시(서버가 만들면 안 되는 출력 — 계약상 기대 아님)** — [위험] 같은 입력을 걸러내지 않고 그대로 보냄 — 옛 대기가 대기를 다시 엶 — 위험: 허가 뒤에도 노드 14 앞에서 멈추고 waiting으로 보인다 — 변환 옵션 {"d3":false}

| 입력 줄(t) | 이렇게 보내면(위험 출력) |
|---|---|
| t0 SIDEA COM/UNIT_REPORT {"at_point":13,"ahead_point":14,"gap_mm":500,"vel":1000,"goal_point":null} | seq 1 `status` {"curNode":13,"nextNode":14,"remainMm":500,"speedMmS":1000,"destNode":null} |
| t200 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 2 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t300 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 3 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t400 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 4 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t500 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 5 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t600 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 6 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t700 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 7 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t800 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 8 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t900 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 9 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t1000 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 10 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t1100 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 11 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t1000 SIDEA COM/UNIT_REPORT {"at_point":13,"ahead_point":14,"gap_mm":200,"vel":0,"goal_point":null} | seq 12 `status` {"curNode":13,"nextNode":14,"remainMm":200,"speedMmS":0,"destNode":null} |
| t1200 SIDEA MOT/GATE_CHECK {"gate":"approved","edge_id":13,"node":14,"held_ms":1000} | seq 13 `pass-ok` {"linkId":13,"node":14,"waitMs":1000} |
| t1150 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 14 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t1300 SIDEA COM/UNIT_REPORT {"at_point":13,"ahead_point":14,"gap_mm":150,"vel":1000,"goal_point":null} | seq 15 `status` {"curNode":13,"nextNode":14,"remainMm":150,"speedMmS":1000,"destNode":null} |

프론트 실측: 넣은 결과 status#1:accepted, pass-wait#2:accepted, pass-wait#3:accepted, pass-wait#4:accepted, pass-wait#5:accepted, pass-wait#6:accepted, pass-wait#7:accepted, pass-wait#8:accepted, pass-wait#9:accepted, pass-wait#10:accepted, pass-wait#11:accepted, status#12:accepted, pass-ok#13:accepted, pass-wait#14:accepted, status#15:accepted / 위치 t1500: 노드 14 · estimated · waiting · wait-node

✅ **계약** — [계약] 허가(1,200) 뒤 더 늦은 대기(1,300) — 새 대기로 보냄

| 입력 줄(t) | 계약상 기대 |
|---|---|
| t0 SIDEA COM/UNIT_REPORT {"at_point":13,"ahead_point":14,"gap_mm":500,"vel":1000,"goal_point":null} | seq 1 `status` {"curNode":13,"nextNode":14,"remainMm":500,"speedMmS":1000,"destNode":null} |
| t200 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 2 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t300 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 3 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t400 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 4 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t500 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 5 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t600 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 6 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t700 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 7 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t800 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 8 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t900 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 9 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t1000 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 10 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t1100 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 11 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t1000 SIDEA COM/UNIT_REPORT {"at_point":13,"ahead_point":14,"gap_mm":200,"vel":0,"goal_point":null} | seq 12 `status` {"curNode":13,"nextNode":14,"remainMm":200,"speedMmS":0,"destNode":null} |
| t1200 SIDEA MOT/GATE_CHECK {"gate":"approved","edge_id":13,"node":14,"held_ms":1000} | seq 13 `pass-ok` {"linkId":13,"node":14,"waitMs":1000} |
| t1250 SIDEA COM/UNIT_REPORT {"at_point":13,"ahead_point":14,"gap_mm":180,"vel":1000,"goal_point":null} | seq 14 `status` {"curNode":13,"nextNode":14,"remainMm":180,"speedMmS":1000,"destNode":null} |
| t1300 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 15 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |

프론트 실측: 넣은 결과 status#1:accepted, pass-wait#2:accepted, pass-wait#3:accepted, pass-wait#4:accepted, pass-wait#5:accepted, pass-wait#6:accepted, pass-wait#7:accepted, pass-wait#8:accepted, pass-wait#9:accepted, pass-wait#10:accepted, pass-wait#11:accepted, status#12:accepted, pass-ok#13:accepted, status#14:accepted, pass-wait#15:accepted / 위치 t1500: 노드 14 · estimated · waiting · wait-node

⚠ **위험 예시(서버가 만들면 안 되는 출력 — 계약상 기대 아님)** — [위험] 허가 시각(1,050)이 이미 보낸 마지막 대기(1,100)보다 이름 — 허가가 무시됨 — 위험: 허가가 late로 버려져 waiting이 남는다(실제 로그에서는 이 순서 0건)

| 입력 줄(t) | 이렇게 보내면(위험 출력) |
|---|---|
| t0 SIDEA COM/UNIT_REPORT {"at_point":13,"ahead_point":14,"gap_mm":500,"vel":1000,"goal_point":null} | seq 1 `status` {"curNode":13,"nextNode":14,"remainMm":500,"speedMmS":1000,"destNode":null} |
| t200 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 2 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t300 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 3 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t400 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 4 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t500 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 5 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t600 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 6 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t700 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 7 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t800 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 8 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t900 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 9 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t1000 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 10 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t1100 SIDEA MOT/GATE_CHECK {"gate":"blocked","edge_id":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} | seq 11 `pass-wait` {"linkId":13,"node":14,"by":"zcu","holder":"OHT-T002","zcu":"Z1"} |
| t1000 SIDEA COM/UNIT_REPORT {"at_point":13,"ahead_point":14,"gap_mm":200,"vel":0,"goal_point":null} | seq 12 `status` {"curNode":13,"nextNode":14,"remainMm":200,"speedMmS":0,"destNode":null} |
| t1050 SIDEA MOT/GATE_CHECK {"gate":"approved","edge_id":13,"node":14,"held_ms":850} | seq 13 `pass-ok` {"linkId":13,"node":14,"waitMs":850} |

프론트 실측: 넣은 결과 status#1:accepted, pass-wait#2:accepted, pass-wait#3:accepted, pass-wait#4:accepted, pass-wait#5:accepted, pass-wait#6:accepted, pass-wait#7:accepted, pass-wait#8:accepted, pass-wait#9:accepted, pass-wait#10:accepted, pass-wait#11:accepted, status#12:accepted, pass-ok#13:late / 위치 t1200: 링크 13 · 800 mm · observed · waiting

근거: live.ts apply pass-ok (대기 시각보다 이른 허가는 late) · pass-wait (닿지 않았으면 다시 엶) · toWire.ts toWireEvents (D3 걸러내기)

## C08. 이벤트 중복

**불변조건**

- 같은 원본 줄(identity = device_id · source · offset)은 한 번만 보낸다
- 같은 seq · 같은 streamSeq는 프론트가 버린다

✅ **계약** — 같은 원본 줄이 두 번(재전송) → 한 번만

| 입력 줄(t) | 계약상 기대 |
|---|---|
| t0 SIDEA COM/UNIT_REPORT {"at_point":3,"ahead_point":4,"gap_mm":600,"vel":1000,"goal_point":null} | seq 1 `status` {"curNode":3,"nextNode":4,"remainMm":600,"speedMmS":1000,"destNode":null} |
| t0 SIDEA COM/UNIT_REPORT {"at_point":3,"ahead_point":4,"gap_mm":600,"vel":1000,"goal_point":null} | 보내지 않음(중복 원본 줄(identity)) |

프론트 실측: 넣은 결과 status#1:accepted / 위치 t0: 링크 3 · 400 mm · observed · moving

✅ **계약** — 내용이 같은 다른 원본 줄 두 개 → 둘 다 보냄, 계산기가 중복으로 거름

| 입력 줄(t) | 계약상 기대 |
|---|---|
| t0 SIDEA COM/UNIT_REPORT {"at_point":3,"ahead_point":4,"gap_mm":600,"vel":1000,"goal_point":null} | seq 1 `status` {"curNode":3,"nextNode":4,"remainMm":600,"speedMmS":1000,"destNode":null} |
| t0 SIDEA COM/UNIT_REPORT {"at_point":3,"ahead_point":4,"gap_mm":600,"vel":1000,"goal_point":null} | seq 2 `status` {"curNode":3,"nextNode":4,"remainMm":600,"speedMmS":1000,"destNode":null} |

프론트 실측: 넣은 결과 status#1:accepted, status#2:duplicate / 위치 t0: 링크 3 · 400 mm · observed · moving

✅ **계약(수신 모듈)** — 같은 seq 두 번 · 같은 Delta 두 번 (계약 메시지 단계 5개 — JSON 참고) → 프론트 실측: 상태 live, 차량 seq 1, {"snapshots":1,"deltas":1,"duplicateEvents":1,"duplicateDeltas":1,"reorderedEvents":0,"resyncs":0,"resyncReasons":{}}

근거: 계약 v0.2 §6-3(identity 중복 제거 뒤 seq) · liveFeed.ts applyEvent · applyDelta (중복) · live.ts observe (duplicate)

## C09. 이벤트 누락

**불변조건**

- 차량 seq 빈틈은 기다렸다(기본 2초, 이 케이스 1초) 채워지지 않으면 Snapshot부터
- streamSeq 빈틈은 바로 Snapshot부터

✅ **계약(수신 모듈)** — 차량 seq 2 누락 — 0.999초엔 아직 기다림, 1초에 다시 맞춤 (계약 메시지 단계 11개 — JSON 참고) → 프론트 실측: 상태 live, 차량 seq 3, {"snapshots":2,"deltas":2,"duplicateEvents":0,"duplicateDeltas":0,"reorderedEvents":0,"resyncs":1,"resyncReasons":{"event-gap":1}} · 중간 점검 0.999초: live · 재동기화 0

✅ **계약(수신 모듈)** — Delta 2 누락 — 바로 다시 맞춤 (계약 메시지 단계 8개 — JSON 참고) → 프론트 실측: 상태 live, 차량 seq 3, {"snapshots":2,"deltas":1,"duplicateEvents":0,"duplicateDeltas":0,"reorderedEvents":0,"resyncs":1,"resyncReasons":{"delta-gap":1}} · 중간 점검 빈틈 직후: resyncing · 재동기화 1

근거: liveFeed.ts applyEvent · armGapCheck (reorderWindowMs) · applyDelta (delta-gap)

## C10. 순서 역전

**불변조건**

- seq가 뒤바뀌어 와도 순번대로 다시 넣는다(재동기화 없음)
- 받은 순서 seq 기준선 — 발생 시각이 이른 위치 관측은 계산기가 late로 버린다

✅ **계약** — 새 관측(1,000) 뒤 옛 관측(500)

| 입력 줄(t) | 계약상 기대 |
|---|---|
| t1000 SIDEA COM/UNIT_REPORT {"at_point":3,"ahead_point":4,"gap_mm":300,"vel":1000,"goal_point":null} | seq 1 `status` {"curNode":3,"nextNode":4,"remainMm":300,"speedMmS":1000,"destNode":null} |
| t500 SIDEA COM/UNIT_REPORT {"at_point":3,"ahead_point":4,"gap_mm":800,"vel":1000,"goal_point":null} | seq 2 `status` {"curNode":3,"nextNode":4,"remainMm":800,"speedMmS":1000,"destNode":null} |

프론트 실측: 넣은 결과 status#1:accepted, status#2:late / 위치 t1000: 링크 3 · 700 mm · observed · moving

✅ **계약(수신 모듈)** — 한 Delta 안 seq 1, 3, 2 (계약 메시지 단계 4개 — JSON 참고) → 프론트 실측: 상태 live, 차량 seq 3, {"snapshots":1,"deltas":1,"duplicateEvents":0,"duplicateDeltas":0,"reorderedEvents":1,"resyncs":0,"resyncReasons":{}}

근거: liveFeed.ts applyEvent (seq 대기 · 이어 넣기) · live.ts observe (late)

## C11. Snapshot 이후 Delta 적용

**불변조건**

- Snapshot의 streamSeq = 반영한 마지막 Delta
- 그 이하 Delta는 이어 붙이지 않는다

✅ **계약(수신 모듈)** — Snapshot(streamSeq 5) + Delta 5 · 6 · 7 (계약 메시지 단계 7개 — JSON 참고) → 프론트 실측: 상태 live, 차량 seq 5, {"snapshots":1,"deltas":2,"duplicateEvents":0,"duplicateDeltas":0,"reorderedEvents":0,"resyncs":0,"resyncReasons":{}}

근거: liveFeed.ts applySnapshot (streamSeq 다음부터 이어 붙임)

## C12. 서버 재시작 · streamId 변경

**불변조건**

- 재시작 = 새 streamId, 차량 seq는 새로 1부터
- 다른 streamId 메시지를 받으면 Snapshot부터

✅ **계약(수신 모듈)** — s1 진행 중 s2 Delta 도착 (계약 메시지 단계 9개 — JSON 참고) → 프론트 실측: 상태 live, 차량 seq 1, {"snapshots":2,"deltas":1,"duplicateEvents":0,"duplicateDeltas":0,"reorderedEvents":0,"resyncs":1,"resyncReasons":{"stream-changed":1}}

근거: liveFeed.ts onMessage (stream-changed) · 계약 v0.2 §4-7

## C13. 위치와 무관한 줄 · 필드 오류 · 계약에 없는 종류

**불변조건**

- 위치와 무관한 줄 · 현재 노드가 없는 상태 송신은 heard(무수신 판단용, D4)
- 필수 필드 오류 줄은 보내지 않는다
- MOT/HALT는 계약에 없다(계산기가 쓰지 않음)
- heard 합치기(v0.2 §6-5, 2초에 최대 1건)를 끈 기준선의 기대다 — 합치면 heard 수와 seq가 달라진다

✅ **계약** — 무관 · 오류 · 일시정지 · cur 없음

| 입력 줄(t) | 계약상 기대 |
|---|---|
| t0 SIDEA IO/SENSOR_X {"x":1} | seq 1 `heard`  |
| t10 SIDEA MOT/REACHED {} | 보내지 않음(필수 필드 오류(node)) |
| t20 SIDEA MOT/HALT {"phase":"start","reason":"lidar"} | 보내지 않음(계약에 없는 종류(pause)) |
| t30 SIDEA COM/UNIT_REPORT {"at_point":0,"ahead_point":null,"gap_mm":null,"vel":null,"goal_point":null} | seq 2 `heard`  |

프론트 실측: 넣은 결과 heard#1:accepted, heard#2:accepted / 위치 (관측 없음)

근거: normalize.ts normalizeRecord (null · ok:false) · live.ts apply heard · compute (offlineMs)

