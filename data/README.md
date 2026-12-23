# data/ — 대외비 데이터 보관 위치 (git 추적 안 함)

시뮬레이터 · 생성 로그 · 실로그 · 레일 맵은 **이 폴더 아래에만** 둔다.
`.gitignore`가 `data/*`를 막고 있어서 이 README 외에는 아무것도 올라가지 않는다.

권장 배치 (각자 로컬):

```
data/
├── ohtsim/        시뮬레이터 (버전별 폴더)
├── logs/          시뮬레이터가 생성한 로그, 받은 실로그
└── maps/          레일 맵
```

- 원문 줄을 커밋 · MR · 지라 · 스크린샷 · 발표 자료 · 외부 서비스에 붙이지 않는다.
- 테스트 픽스처는 우리가 만든 가짜 로그만 쓴다.
- 프로젝트 종료 시 이 폴더를 삭제한다.

## 로그 스키마 (`data/schema/`)

저장소의 이벤트 이름 · 필드 · 알람 코드는 **지어낸 샘플**이다. 실제 스키마는 `data/schema/`에 두고 따로 전달한다.
폴더가 없으면 샘플로 빌드 · 실행되고, 실제 로그를 넣으면 요약 · 알람 · 지도 위치가 나오지 않는다.

| 파일 | 내용 |
|---|---|
| `names.json` | 실제 이벤트 · 필드 · 로그 종류(로거) 이름 ↔ 코드가 쓰는 샘플 이름 |
| `event-labels.json` · `event-summary.json` | 이벤트 설명 · 목록 요약 필드 |
| `part-logs.json` · `alarms.json` | 부품별 로그 종류 · 알람 코드 |
| `log-data-schema.json` · `log-data-paths.json` | data 검증 규칙 · 검색 가능한 경로 |
| `noise-rules.json` | 노이즈 분류 규칙 |
| `log-row.ts` | 위 두 파일의 원본 타입. 고치면 `frontend`에서 `node scripts/generate-log-data-schema.mjs ../data/schema` |

읽는 방법:

- 프런트 개발 · 빌드: `data/schema/`가 있으면 자동으로 읽는다(`OHT_SCHEMA_DIR`로 바꿀 수 있다).
- 백엔드 `./gradlew bootRun`: 자동. 테스트는 항상 샘플을 쓴다.
- Java · Rust 실행 파일: 환경 변수 `OHT_SCHEMA_DIR`에 폴더를 준다.
- Docker: `-f infra/compose.schema.yml`을 덧붙인다.

`data/schema/`가 있는 셸에서 `OHT_SCHEMA_DIR`를 설정한 채 Rust 테스트를 돌리면 실패하므로 비워 두고 돌린다.
