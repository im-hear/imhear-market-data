# 기업 뉴스 10분 수집 · #43

뉴스 검색 결과의 신규·수정·중복을 판별해 PostgreSQL과 Outbox에 저장한다.
사용자별 알림은 후속 작업이다. Kafka Publisher와 기존 이벤트 계약은 변경하지 않았다.

기본 운영 주기는 [시간대별·휴장일 정책](news-polling-policy.md)으로 변경했다. 아래 고정600초 설명은 기존 구현의 기본값이며, --interval을 명시할 때만 고정 주기를 사용한다.

## 수집 대상과 범위

- 기본 목록: 패키지의 `news/kospi-top100.json`, 100개 기업.
- 2026-12-10 관측한 코스피 시가총액 순서와 기존 827개 기업 목록의 교집합이다.
  우선주 중복·ETF를 제외한다. [선정 증거](evidence/news-top100-universe-2026-12-10.json)에 원래 순위·조회 URL·기준 시각이 있다.
  두 페이지는 원자적 시점의 순위가 아니며, 매일 자동 갱신하는 목록도 아니다.
- 기본 600초 간격, 실행 시작 기준 다음 tick. 밀린 실행을 몰아서 하지 않는다.
- 매번 최근 2시간을 겹쳐 조회한다. 최대 10페이지이며 검색 API의 조회 상한 밖 데이터는 보장하지 않는다.
- 원문 본문을 다운로드하거나 본문 변경을 추적하지 않는다. API의 기사 공통 필드와 검색어별 요약을 기존 계약대로 보존한다.
- 한 기업당 1페이지라면 하루 14,400회다. 추가 페이지와 HTTP 재시도도 예약 예산에 포함한다.
  로컬 기본 상한은 앱 키별 한국 날짜 기준 20,000회다. 다른 서비스의 호출량은 알 수 없으므로 공급자 콘솔 한도도 확인한다.

공식 문서: [뉴스 검색 API](https://api.ncloud-docs.com/docs/naver-api-hub-search-news).
목록 변경 시 `select_top_companies`로 검증한 별도 targets JSON을 `--targets`로 지정하고,
출처·관측 시각·선정 정책을 함께 기록한다. 기존 조회 결과와 일정은 삭제하지 않는다.

## 로컬 실행

DB 앱 설정과 제공자 설정은 추적하지 않는 서로 다른 파일에 둔다. 아래 파일명은 예시다.
관리자 자격 증명을 수집기에 전달하지 않는다.

```powershell
uv run --env-file .env.documents.local python -m imhear_market_data.news init
uv run --env-file .env.documents.local python -m imhear_market_data.news --env-file .env.news.local watch --once
uv run --env-file .env.documents.local python -m imhear_market_data.news --env-file .env.news.local watch
```

`init`은 기존 news v1/v2를 보존하고 v3 일정 테이블과 v4 공급자 대기·공백 상태를 추가한다. 먼저 실행한다.
`--once`는 현재 기한이 된 대상만 한 번 처리한다. 실패·상한 도달·미복구 공백·공급자 대기가 있으면 종료 코드2,
모두 성공하거나 아직 실행 시각 전이면0이다.

Docker에서는 `compose.pipeline.yaml`, `compose.documents.yaml`, `compose.news.yaml`을 합친다.
`DOCUMENTS_ENV_FILE`은 앱 DB 설정, `POSTGRES_ENV_FILE`은 기존 PostgreSQL 컨테이너의 관리자 설정 경로다.
후자는 PostgreSQL 서비스에만 들어간다.

```powershell
docker compose --env-file .env.news.local -p imhear-data-v1 -f compose.pipeline.yaml -f compose.documents.yaml -f compose.news.yaml --profile news config --quiet
docker compose --env-file .env.news.local -p imhear-data-v1 -f compose.pipeline.yaml -f compose.documents.yaml -f compose.news.yaml --profile news up --build --no-deps -d news-collector
docker compose --env-file .env.news.local -p imhear-data-v1 -f compose.pipeline.yaml -f compose.documents.yaml -f compose.news.yaml --profile news logs --tail 20 news-collector
```

PostgreSQL이 먼저 정상이어야 한다. 다른 서비스/볼륨을 내리지 않는다.
수집기만 시작하며 Publisher는 별도로 선택한다. 수집기 재시작 정책은 `on-failure:3`이다.
정상 중지 후 재개하려면 다시 `up -d news-collector`한다.
SIGTERM은 정리 후 종료하고 세션 잠금이 해제된다. 일회성 watch 중단은 종료 코드130이며 정상 완료와 구분한다. 재개해도 저장된 다음 실행 시각은 유지된다.

## 실패와 복구

| 조건 | 동작 |
| --- | --- |
| 한 기업의 일시 오류 | 그 기업만 60/120/240초 재시도 후 600초; 나머지 기업 계속 |
| 잘못된 대상 데이터 | 해당 기업만 일시 정지, `next_run_at=NULL`; 원인 수정 후 `--reset-errors`로 명시 재개 |
| 인증·설정 오류 | 전체 실패, 자동 무한 재시도 없음 |
| DB 세션 손실 | 같은 연결의 leader 잠금도 상실; 연결을 정리하고 제한된 전역 재시도 |
| 중복 수집기 실행 | advisory lock을 얻지 못한 수집기는 API 요청 전 종료 |
| 로컬 일일 예산 소진 | 다음 한국 자정까지 전체 대기 |
| HTTP429 | Retry-After와 기본 간격 중 긴 시간만큼 전체 대기; 24시간 초과 대기값은 전체를 영속 정지하고 원인 확인 후 명시 재개 |
| 검색 상한 도달 | `coverage=capped`, 부분 결과와 Outbox는 보존, 마지막 성공 시각 갱신 안 함 |

페이지 저장·Outbox·checkpoint는 기존 트랜잭션을 사용한다.
원천 커밋 후 일정 저장 전에 중단되면 다시 조회할 수 있지만 동일 기사/버전의 Outbox가 중복 생성되지 않는다.
2시간 이상 중단됐거나 capped가 남으면 기존 `collect` 명령으로 기간·대상·호출 예산을 정해 명시 백필한다.
`watch` 재시작만으로 장기간 누락이 복구됐다고 판단하지 않는다.

## 상태 확인

```sql
SELECT symbol, search_query, next_run_at, last_started_at, last_succeeded_at,
       failures, last_error_code, coverage, observed, changed, events
FROM naver_news_collection_state
ORDER BY priority;

SELECT count(*) AS paused_targets
FROM naver_news_collection_state WHERE next_run_at IS NULL;

SELECT count(*) AS pending_events FROM naver_news_outbox WHERE published_at IS NULL;
```

시각은 TIMESTAMPTZ이며 연결 기본 시간대는 UTC다. DataGrip 세션 시간대에 따라 표시가 달라질 수 있다.
목록에서 제외한 과거 대상도 기록은 남으므로 실제 운영 대상100개와 구분한다.
로그에는 runId·cycleId·symbol·coverage·건수·다음 실행 시각·안전한 오류 코드가 있다.
`outcome=partial`과 `target-paused`는 수집 완료가 아니다. 비밀값과 기사 원문은 로그에 남기지 않는다.

## 검증

전용 `*_test` DB와 고정 HTTP fixture로 신규/수정/중복, 대상별 실패, 일정 보존,
leader 경합, 예산과 한국 자정, 429 대기, capped와 커밋 후 재처리를 확인한다.
`tools/benchmark_news_schedule.py`는 외부 호출 없이 대상100개의 일정 조회와 상태 저장을 측정한다.
기존 `tools/benchmark_documents.py`는 원천 저장/중복 재생 성능을 측정한다.
실제 수집·성능 결과는 별도 증거 파일에 기록하며 합성 측정과 구분한다.

## 재시작·공백 경계 (v4)

v3는 실제 DB에 적용된 이력이 있어 수정하지 않고 v4를 추가했다.
앱 키 해시별 `naver_news_collector_control`에 공급자 대기를 저장한다.
리더가 바뀌거나 targets 목록에 새 기업이 추가돼도 같은 앱의 429 대기를 건너뛰지 않는다.
24시간 초과 Retry-After는 `blocked=true`로 운영자 확인 전까지 호출하지 않는다.
원인 확인 후 수집기를 중지하고 `watch --reset-errors`로 재개한다.
기한이 남은 일반 cooldown은 이 옵션으로 지우지 않는다.

일시적인 HTTP5xx의 인라인 재시도 상한과 일정 재시도를 구분한다.
503 Retry-After60은 기업을 영구 정지하지 않고 최소60초 후 재시도한다.
일일 예산 오류에는 차단한 한국 날짜의 자정 시각이 들어가므로,
자정을 넘겨 오류를 받아도 새날을 통째로 쉬지 않는다.

기업 조회 시작 시 30분 동안 해당 대상을 보류한다. 정상 결과/대상 오류는 이를 실제 다음 실행 시각으로 교체한다.
갑작스러운 프로세스 종료·리더 승계에서는 완료를 못 본 대상이 최대30분 뒤 재시도될 수 있다.
HTTP 직전에도 같은 DB 세션을 확인한다. 이미 진행 중인 외부 GET을 원자적으로 취소할 수는 없으므로
공급자 조회의 exactly-once를 보장하지 않는다. 원천·Outbox 저장은 기존 멱등성으로 보호한다.

마지막 관측 범위와 다음2시간 조회 사이 공백은 `gap_start/gap_end`에 보존하고 `coverage=gap`,
주기 집계 `outcome=partial`로 표시한다. 이후 정상 조회만으로 공백이나 이전 전체 성공 시각을 지우지 않는다.
여러 공백이 생기면 두 필드는 모든 미확인 구간을 포함한 바깥 경계다. 구간 사이에도 데이터가 있을 수 있다.
기존 collect 명령으로 백필해도 이 경고는 자동 해제되지 않는다.
운영자가 해당 기업의 경계 전 구간을 백필·검증한 후에만 아래와 같이 명시 해제한다.

```sql
-- 수집기를 중지하고 해당 종목/검색어의 gap_start~gap_end 복구를 확인한 후 실행
UPDATE naver_news_collection_state
SET gap_start=NULL, gap_end=NULL
WHERE symbol='<검증한 종목코드>' AND search_query='<검증한 검색어>';
```

해제 후 다음 정상 watch가 coverage와 마지막 전체 성공 시각을 갱신한다.
v3 이력에는 정확한 조회 시작 경계가 없어 첫 v4 관측 전에는 이전 성공 완료 시각을 공백 탐지의 기준으로 사용한다.
앱 대기 상태도 함께 확인한다.

```sql
SELECT paused_until, blocked, reason FROM naver_news_collector_control;
SELECT symbol, gap_start, gap_end, last_window_end
FROM naver_news_collection_state WHERE gap_start IS NOT NULL;
```
