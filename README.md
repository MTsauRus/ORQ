# Log Collector

OHT(반송 차량)가 각자 로컬에 쌓는 로그 파일을 Fluent Bit으로 수집해 공통 JSON 스키마로 정규화하고,
Kafka로 완충한 뒤 ClickHouse에 중앙 저장해 자체 대시보드에서 통합 검색·시각화하는 로그 파이프라인.

> SSAFY 15기 자율 프로젝트

## 저장소 구조

```
agent/      Fluent Bit 설정 (장비 쪽)
backend/    Spring Boot 수집 서버 · 조회 API
rust/       Rust 수집 · 저장 · 조회 구현
frontend/   대시보드 (React · Vite · TypeScript)
infra/      docker compose · ClickHouse 초기 스키마 · 관측 설정
bench/      부하 테스트 · 유실 검증 · 벤치마크 스크립트
ai/         이상 탐지
data/       대외비 데이터 (git 추적 안 함)
```

## 로컬 실행

실제 로그 스키마로 띄우는 방법과 개발 PC에서 직접 실행하는 방법은 [RUNNING.md](RUNNING.md)를 본다. 저장소만으로는 지어낸 샘플 스키마로 동작한다.

Docker의 Linux 컨테이너 엔진과 Compose가 필요하다. 저장소 루트에서 실행한다.
처음 실행할 때 외부 이미지와 빌드 의존성을 내려받을 수 있어 네트워크가 필요하다.

LB 구성(Fluent Bit → Nginx → Spring backend → Kafka → ClickHouse):

```bash
docker compose --env-file infra/lb/lb.env.example -p oht-lb -f infra/compose.lb.yml up -d --build
# 화면: http://127.0.0.1:18000
python bench/lb/verify_pipeline.py
```

1대 전체 파이프라인(수집 → 저장 → 조회 화면):

```bash
docker compose -p oht-prototype -f infra/compose.prototype.yml up -d --build   # 화면 http://127.0.0.1:15173
python bench/prototype/smoke.py                                                # 합성 입력으로 전 구간 확인
```

## 검증

```bash
cd backend && ./gradlew build
cd frontend && npm run typecheck && npm run lint
```
