# Log Collector — AI 도구 공통 지침

개인 지침은 루트 `CLAUDE.local.md`에 둔다(추적 안 함).

## 반드시

- **대외비**: `data/` 아래 파일을 다른 폴더로 복사하거나, 커밋 · MR · 이슈 · 테스트 픽스처에 원문 줄을 넣지 않는다. 테스트 입력은 같은 형식의 가짜 줄로 만든다.
- **회사명**은 저장소 어디에도, 커밋 메시지와 MR에도 쓰지 않는다.
- **커밋 형식**: `<타입>: <PART>_[<요구사항ID>]_<한국어 설명>`. 타입은 feat · fix · perf · refactor · docs · chore · style.
- **브랜치**: `dev`에서 `<식별문구>_<요구사항ID>`로 딴다. `dev` · `master`에 직접 커밋하지 않는다.
- **커밋 메시지에 AI 서명(`Co-Authored-By` 등)을 넣지 않는다.**
- 커밋 · 푸시는 사용자가 명시적으로 요청할 때만.

## 검증

```bash
cd backend  && ./gradlew build
cd frontend && npm run typecheck && npm run lint
```
