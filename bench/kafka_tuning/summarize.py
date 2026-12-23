from pathlib import Path
import json,math,statistics,datetime,html
from paths import OUT
def collect():
 return [json.loads(f.read_text(encoding='utf-8')) for f in (OUT/'results').glob('*/summary.json')]
def number(n):return f'{n:,.0f}' if n is not None else '-'
def write():
 rows=collect();base=next((r for r in rows if r['label']=='c01-b0500'),None)
 lookup={(r['concurrency'],r['batch']):r for r in rows if r['label']==f"c{r['concurrency']:02d}-b{r['batch']:04d}"}
 columns=[500,100,2000,3000,4000,5000]
 table=['|소비자|'+ '|'.join(str(b) for b in columns)+'|','|---|'+ '|'.join(['---:']*6)+'|']
 for c in [1,2,4,6,8,12,24]:table.append('|'+str(c)+'|'+'|'.join(number(lookup.get((c,b),{}).get('records_per_s')) for b in columns)+'|')
 ranked=sorted([r for r in rows if r.get('passed')],key=lambda r:r['records_per_s'],reverse=True)
 lines=['# Kafka → store → ClickHouse 설정 비교','',f'갱신: {datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=9))).isoformat(timespec="seconds")}',
 '',f'완료한 기본 조합: {len(lookup)}/42. 추가 확인 포함 성공 실행: {len(rows)}.',
 '', '## 시험 조건', '',
 '- 로컬 Docker Linux: 16 vCPU, 메모리 약 23.5GiB. Kafka 4.3.1, ClickHouse 26.10.3.7, Java 21.',
 '- 한 store JVM의 consumer concurrency를 비교한다. store 컨테이너 수를 늘리는 시험은 아니다.',
 '- 입력: 기업 자료를 쓰지 않은 합성 정상 로그 120만 건, 장비 1000개 × 1200건. 모든 기본 조합이 동일한 Kafka 레코드를 소비한다.',
 '- Kafka 24파티션·복제1·acks=all·zstd·named volume. Kafka 힙1GiB/컨테이너1.5GiB, ClickHouse 컨테이너6GiB/서버 메모리 상한5GiB.',
 '- 기본 행렬의 store는 G1·힙1.5GiB·컨테이너2GiB로 고정. ingest는 사전 적재 후 중지해 소비 구간만 비교한다.',
 '- 한 poll 배치당 동기 INSERT·저장 성공 후 batch commit 유지. 최대 poll 건수만 변경하며 fetch 크기·기본 연결 풀10은 유지한다.',
 '- 각 조합은 새 소비자 그룹·새 DB. 순서 seed=1102로 섞고 기준 조합을 먼저 실행한다. OS 캐시는 비우지 않는다.',
 '- QueueMonitor 간격1초, 별도 read-only DB/cgroup 관측. 외부 oht-dist 컨테이너가 실행되어 CPU 독점 환경은 아니다.',
 '- 처리량 = 120만 건 ÷ 리스너 start 요청부터 최종 commit lag=0이 관측될 때까지. JVM 부팅은 제외하지만 소비자 가입·JIT 초기 비용과 최대 약1초 관측 오차가 포함된다.',
 '- central_records_per_s는 누적 저장 건수10~90% 구간의 표본 기울기다. 종료 전체 처리량과 구분한다.',
 '- 모든 성공 실행에서 FINAL 건수·유일identity·offset 합·raw_bytes 합·장비별 건수·실패행0을 독립 seed manifest와 대조한다. 원문 전체의 byte-for-byte 복원 검증은 아니다.',
 '- 고정 backlog 소진 시험이므로 이 표만으로 지속 유입 최대 용량·운영 p95·분산 환경 개선율을 주장하지 않는다.',
 '', '## 전체 처리량 (건/초)', '',*table,'', '## 실행별 상세', '',
 '|실행|소비자|poll 상한|전체 건/초|중앙 구간 건/초|소진 초|평균 INSERT ms|평균 배치 행|GC 초|INSERT 실패|검증|',
 '|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|']
 for r in ranked:
  lines.append(f"|{r['label']}|{r['concurrency']}|{r['batch']}|{number(r['records_per_s'])}|{number(r['central_records_per_s'])}|{r['drain_seconds']:.2f}|{r['insert_mean_ms']:.1f}|{r['mean_batch_rows']:.0f}|{r['gc_seconds']:.3f}|{r['insert_failures']:.0f}|PASS|")
 lines+=['','## 해석 시 주의','',
 '- 입력의 파티션당 레코드 수는 37,200~69,600건이다. 같은 장비 키 해시를 유지하므로 24개 소비자의 종료 시점에는 파티션 편차가 영향을 준다.',
 '- 소비자별 rebalance_total의 합은 소비자 수만큼 초기 가입을 포함한다. 숫자가12/24라는 이유만으로 반복 리밸런스라고 판단하지 않는다.',
 '- producer에 소비자 수만큼의 병렬성이 자동으로 생기지 않으며, ClickHouse 연결 풀·CPU·병합 비용도 별도 상한이다.',
 '- 오래된 미처리 나이는 동일 seed가 만들어진 시각을 기준으로 계속 증가한다. 조합 간 성능 비교에는 사용하지 않는다.',
 '- 초기 도구의 consumer 목록/개수 판정 오류로 중단한 실행은 excluded-first-harness-attempt/에 보존하며 위 표에서 제외한다.',
 '', '원본: `seed.json`, `order.json`, `matrix.json`, `observer.jsonl`, 각 `results/<case>/configuration.json`, `samples.jsonl`, `before.prom`, `after.prom`, `broker-*.json`, `verification.json`, `query-stats.json`, `container-stats.json`.']
 (OUT/'REPORT.md').write_text('\n'.join(lines)+'\n',encoding='utf-8')
 public={'updated_at':datetime.datetime.now(datetime.timezone.utc).isoformat(),'matrix_completed':len(lookup),'runs':rows}
 (OUT/'all-results.json').write_text(json.dumps(public,ensure_ascii=False,indent=2),encoding='utf-8')
 if ranked:print('completed',len(lookup),'best',ranked[0]['label'],number(ranked[0]['records_per_s']))
if __name__=='__main__':write()
