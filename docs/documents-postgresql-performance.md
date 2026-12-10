# PostgreSQL 이관 성능 비교 · 2026-12-10

이 문서의 기존 수치는 최초 v1 JSONB 어댑터 측정이다. v2 JSON 호환 변경 후 최종 재측정은 별도 수행하며 과거 원시 표본은 보존한다.

측정 도구의 동일한 합성 입력을 MySQL 저장 어댑터와 PostgreSQL 저장 어댑터에 순서대로 실행했다.
Windows·Python 3.13.18, Docker MySQL 8.4.13 / PostgreSQL 17.12, 앱 계정, 전용 _test DB를 사용했다.
외부 제공자·Kafka 호출은 0회다. 100건, 워밍업 1회, 측정 5회이며 p95는 nearest-rank(5개 중 최댓값)다.

| 시나리오 | MySQL p95(ms) | PostgreSQL p95(ms) | 사전 제안 예산 |
| --- | ---: | ---: | ---: |
| dart batchInsertMs | 571.1 | 526.1 | 2000 |
| dart batchReplayMs | 373.7 | 334.4 | 2000 |
| dart storageDuringDeliveryMs | 11.4 | 9.8 | 1000 |
| news batchInsertMs | 1274.4 | 1054.7 | 2000 |
| news batchReplayMs | 1077.5 | 938.6 | 2000 |
| news storageDuringDeliveryMs | 20.7 | 23.6 | 1000 |

발행 대기 중 다른 연결 저장은 두 DB·두 도메인 모두 5/5 성공했다.
2종목 수정에서 삼성전자 검색어·요약이 SK하이닉스 근거와 섞인 이벤트는 두 차례 측정 모두 0건이었다.

뉴스 2종목 수정의 첫 p95는 1,022.8→1,190.0ms로 높아져 같은 입력을 다시 측정했다.
재측정은 1,297.9→1,077.4ms였다. 두 번의 방향이 달라 일관된 회귀나 개선으로 해석하지 않는다.
두 경우 모두 3초 예산 이내다. 운영 처리량·최대 부하·실제 제공자 수신 지연 SLA를 입증한 결과는 아니다.

## 재현

기존 MySQL 접속 파일이 있는 폴더를 DOCUMENTS_PROJECT_ROOT에 지정한다.
PostgreSQL은 DOCUMENT_PG_ENV_FILE에 앱 설정 파일 경로를 지정한다. 도구는 고정된 _test DB만 사용한다.

~~~powershell
$env:DOCUMENTS_PROJECT_ROOT = '<MySQL 로컬 설정 파일이 있는 폴더>'
$env:DOCUMENT_PG_ENV_FILE = (Resolve-Path .env.documents.local).Path
$env:DOCUMENTS_DB_ENGINE = 'mysql' # 다음 실행은 postgres
uv run python tools/benchmark_documents.py . news issue41 var/perf-news-mysql.json
uv run python tools/benchmark_documents.py . dart issue41 var/perf-dart-mysql.json
uv run python tools/benchmark_news_revisions.py . issue41 var/perf-revisions-mysql.json
~~~

PostgreSQL 도구 대상은 imhear_documents_restore_test다. MySQL 대상은 imhear_documents_test다.
소유 역할로 별도 DB를 준비하며 업무 DB와 이름을 섞지 않는다. 두 엔진을 동시에 측정하지 않는다.
복사 도구의 대량 COPY 시간은 이 100건 처리 측정과 다른 운영 작업이다.
실제 복사에서 15초 제한에 걸린 뒤 전체 롤백을 확인했고, 이관 트랜잭션에만 유한한 10분 제한을 적용했다.
Worker의 statement_timeout=15s와 lock_timeout=10s는 유지한다.

원시 표본:
- [document-pg-dart-mysql.json](evidence/document-pg-dart-mysql.json)
- [document-pg-dart-postgres.json](evidence/document-pg-dart-postgres.json)
- [document-pg-news-mysql.json](evidence/document-pg-news-mysql.json)
- [document-pg-news-postgres.json](evidence/document-pg-news-postgres.json)
- [document-pg-news-revisions-mysql-repeat.json](evidence/document-pg-news-revisions-mysql-repeat.json)
- [document-pg-news-revisions-mysql.json](evidence/document-pg-news-revisions-mysql.json)
- [document-pg-news-revisions-postgres-repeat.json](evidence/document-pg-news-revisions-postgres-repeat.json)
- [document-pg-news-revisions-postgres.json](evidence/document-pg-news-revisions-postgres.json)


## 최종 v2 JSON 재측정

같은 도구·입력·전용 DB·워밍업 1회/측정 5회로 최종 JSON 어댑터를 다시 측정했다.
아래는 v2 결과이며 위 v1 JSONB 원시 파일을 덮어쓰지 않았다.

| 시나리오 | v2 p95(ms) | 예산(ms) |
| --- | ---: | ---: |
| dart batchInsertMs | 709.7 | 2000 |
| dart batchReplayMs | 391.3 | 2000 |
| dart storageDuringDeliveryMs | 10.4 | 1000 |
| news batchInsertMs | 1195.4 | 2000 |
| news batchReplayMs | 1160.0 | 2000 |
| news storageDuringDeliveryMs | 22.5 | 1000 |
| news two-symbol revision | 1117.4 | 3000 |

v2 공시 저장의 첫 p95는 709.7ms로 이전 MySQL 571.1ms보다 높아 두 엔진을 다시 측정했다.
재측정은 MySQL 640.1ms / PostgreSQL 526.3ms로, 같은 방향의 회귀는 재현되지 않았다.
새 코드가 항상 더 빠르다고 주장하지 않으며 모든 표본이 사전 예산 이내다.
발행 중 다른 연결 저장도 5/5 성공했다. 뉴스 2종목 수정의 검색어·요약 혼용은 0건이었다.

- [document-pg-dart-mysql-v2-repeat.json](evidence/document-pg-dart-mysql-v2-repeat.json)
- [document-pg-dart-postgres-v2-repeat.json](evidence/document-pg-dart-postgres-v2-repeat.json)
- [document-pg-dart-postgres-v2.json](evidence/document-pg-dart-postgres-v2.json)
- [document-pg-news-postgres-v2.json](evidence/document-pg-news-postgres-v2.json)
- [document-pg-news-revisions-postgres-v2.json](evidence/document-pg-news-revisions-postgres-v2.json)
