# 실행 방법

모든 명령은 저장소 루트에서 시작한다.

## 1. 먼저 고를 것: 샘플 스키마 / 실제 스키마

| | 샘플 스키마 | 실제 스키마 |
|---|---|---|
| 필요한 것 | 저장소만 | 저장소 + 따로 받은 `data/schema/` 폴더 |
| 용도 | 구조 확인 · 시연 · 테스트 | 실제 로그 수집 · 조회 |
| 실제 로그를 넣으면 | 원문은 저장 · 검색되지만 요약 · 알람 · 지도 위치 · 노이즈 분류가 나오지 않는다 | 정상 동작 |

실제 스키마를 쓰려면 받은 폴더를 `data/schema/`에 둔다. 이 폴더는 git이 추적하지 않는다. **커밋하거나 밖으로 옮기지 않는다.**

```
data/schema/
  names.json  event-labels.json  event-summary.json  part-logs.json  alarms.json
  log-data-schema.json  log-data-paths.json  noise-rules.json  log-row.ts
```

## 2. Docker로 전체 띄우기

Docker(Linux 컨테이너)와 Compose v2가 필요하다. 처음에는 이미지와 의존성을 내려받는다.

### 1대 구성 (수집 → 저장 → 조회 화면), http://127.0.0.1:15173

샘플 스키마:

```bash
docker compose -p oht-prototype -f infra/compose.prototype.yml up -d --build
```

실제 스키마:

```bash
docker compose -p oht-prototype -f infra/compose.prototype.yml -f infra/compose.schema.yml up -d --build
```

### LB 구성 (Fluent Bit → Nginx → backend → Kafka → ClickHouse), http://127.0.0.1:18000

샘플 스키마:

```bash
docker compose --env-file infra/lb/lb.env.example -p oht-lb -f infra/compose.lb.yml up -d --build
```

실제 스키마 (**파일 이름이 다르다**. LB에는 `compose.schema.lb.yml`):

```bash
docker compose --env-file infra/lb/lb.env.example -p oht-lb -f infra/compose.lb.yml -f infra/compose.schema.lb.yml up -d --build
```

- 화면은 스키마를 **빌드할 때** 담는다. 샘플 ↔ 실제를 바꾸면 `--build`를 붙여 다시 올린다.
- `data/schema/`가 없는 PC에서는 `compose.schema*.yml`을 붙이지 않는다.
- 수집 에이전트(Fluent Bit)는 장비 폴더 아래 `<계열>/<종류>/<YYYYMMDD>_<HH>_<종류>.jsonl`, `<계열>/<종류>_<YYYYMMDD>_<HH>.jsonl` 모양의 파일을 모은다. 폴더 이름은 보지 않으므로 샘플 · 실제 스키마 모두 따로 설정이 없다.
- 내릴 때는 올릴 때와 같은 `-p`, `-f`에 `down`. `down -v`는 저장 데이터까지 지운다.
- 그 밖의 compose(분산 · Rust 구성)는 덧붙임 파일이 없다. Java · Rust 서비스마다 아래 첫 블록을, 화면을 빌드하는 서비스에는 둘째 블록을 더한다.

```yaml
    environment:
      OHT_SCHEMA_DIR: /schema
    volumes:
      - <data/schema 절대 경로>:/schema:ro
```

```yaml
    build:
      additional_contexts:
        schema: <data/schema 절대 경로>
      args:
        OHT_SCHEMA: real   # 빠뜨리면 샘플로 빌드된다
      no_cache: true
```

- 화면 이미지는 `OHT_SCHEMA`(sample · real)로 Docker 빌드 캐시를 나눈다. Docker 는 `schema` 빌드 컨텍스트의 내용을 캐시 판정에 쓰지 않아서, 이 값이 없으면 실제로 빌드한 화면을 샘플 빌드가 재사용한다(반대도). `docker build` 를 직접 쓸 때도 `--build-context schema=… --build-arg OHT_SCHEMA=real` 을 같이 넘긴다.

## 3. 개발 PC에서 직접 실행

JDK 25, Node 24, Docker가 필요하다. Kafka와 ClickHouse는 1대 구성의 것만 띄워 쓴다.

```bash
docker compose -p oht-prototype -f infra/compose.prototype.yml up -d kafka clickhouse
```

backend (8080). `data/schema/`가 있으면 자동으로 읽는다.

```bash
cd backend && ./gradlew bootRun
```

화면 개발 서버. `data/schema/`가 있으면 자동으로 읽는다.

```bash
cd frontend && npm ci && VITE_API_TARGET=http://127.0.0.1:8080 npm run dev
```

`data/schema/`가 있는 PC에서 **샘플로** 띄우려면:

```bash
cd backend && OHT_SCHEMA_DIR= ./gradlew bootRun
```

```bash
cd frontend && OHT_SCHEMA_DIR=/none VITE_API_TARGET=http://127.0.0.1:8080 npm run dev
```

`npm run build`도 `data/schema/`를 자동으로 읽는다. **그렇게 만든 `dist/`에는 실제 스키마가 들어 있으므로 외부에 배포하지 않는다.**

### Rust 구현

실행 파일에는 환경 변수를 직접 준다. 없으면 샘플로 동작한다.

```bash
export OHT_SCHEMA_DIR="$PWD/data/schema"
```

## 4. 지도 · 3D · 실시간 차량 화면

레일 맵 파일이 있어야 켜진다. 맵은 저장소에 없고 따로 받는다. backend에 `OHT_MAP_PATH`(레일 맵), `OHT_MAP3D_PATH`(3D 맵) 환경 변수로 파일 경로를 준다.
분산 구성은 `OHT_DIST_MAP_DIR` · `OHT_DIST_MAP_PATH` · `OHT_DIST_MAP3D_PATH`를 쓴다. 1대 · LB 구성의 compose에는 맵 설정이 없다.

## 5. 확인

```bash
python3 bench/prototype/smoke.py          # 1대 구성: 합성 입력으로 전 구간
python3 bench/lb/verify_pipeline.py       # LB 구성
cd backend && ./gradlew build             # 테스트는 항상 샘플 스키마
cd frontend && npm run typecheck && npm run lint
```

- `bench/`의 검증 도구는 샘플 이름으로 입력을 만든다. **샘플 스키마로 띄운 상태에서** 돌린다.
- Rust 테스트(`cargo test`)는 `OHT_SCHEMA_DIR`를 비우고 돌린다.
