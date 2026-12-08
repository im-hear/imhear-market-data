# 키움 최신가 이벤트 실행 계획

> **For agentic workers:** Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** 키움 최신 체결을 `quote.updated` 이벤트로 BE에 전달한다.
**Architecture:** 기존 종목 잠금·최신가 갱신과 같은 MySQL 트랜잭션에 Outbox를 기록한다.
기존 publisher가 `imhear.{dataset}.derived.v1`에 종목코드 key로 발행한다.
**Tech Stack:** Python 3.13, MySQL, Redis, Kafka, pytest.
**Spec:** [이슈 #33](https://github.com/im-hear/imhear-market-data/issues/33), 사용자가 이 브랜치에서 구현·커밋을 승인했다.

## Global Constraints

- DATA만 수정한다. BE SSE·FE 연결은 후속이다.
- 기존 KIS 출력은 유지하며 키움 live/replay 데이터셋에만 새 이벤트를 추가한다.
- 최신 순서가 전진한 체결이면 가격이 같아도 발행한다. 중복·역순은 발행하지 않는다.
- 가격은 원화 정수 문자열, asOf는 원천 체결 시각, receivedAt은 수신 시각이다.
- 원문·자격 증명은 이벤트에 포함하지 않는다. replay는 sample=true다.
- DB 최신가·Outbox는 원자적이나 Redis 갱신과 Kafka 발행은 서로 독립이다.
- 실제 인프라 검증은 고유 replay namespace를 사용한다. live 데이터는 수정하지 않는다.

## Review Focus

- 같은 초의 누적량 순서, 동일 가격 새 체결: Task 1.
- 중복·충돌·지연 체결이 최신가를 후퇴시키지 않음: Task 1.
- Outbox 기록 실패 시 파생 상태 전체 rollback: Task 1.
- DB 커밋 후 Redis 실패와 Kafka ack 후 재발행: Task 2.
- BE가 원문 없이 중복·역순을 판별하고 재연결할 수 있는 계약: Task 3.

### Task 1: 최신가 이벤트 생성

**Files:** `src/imhear_market_data/processing.py`, `tests/test_quote_events.py`.
**Interfaces:** `process_tick(db, tick, ...)`의 최신가 갱신 분기에서 기존 `enqueue` 사용.
출력은 기존 envelope + `type=quote.updated`; data에는 sourceEventId, market, price,
currency, asOf, receivedAt, source, orderKey, sample, coverage를 담는다.

- [x] 실제 MySQL에서 최초·동가 새 체결·중복·역순·같은 초·충돌·rollback 테스트 작성.
- [x] `PIPELINE_INTEGRATION=1 ... pytest tests/test_quote_events.py -q`로 새 이벤트 부재 실패 확인.
- [x] 최신가 갱신 분기에 이벤트 생성 추가. DB 스키마는 변경하지 않는다.
- [x] 집중 테스트 및 전체 테스트 통과 후 `[Feat] #33:` 커밋.

### Task 2: 수신부터 전달까지 복구 검증

**Files:** `tests/test_quote_events.py`, `tests/test_kiwoom_pipeline.py`.
**Interfaces:** 기존 수집기/파서 → Kafka → `consume_one` → Redis/Outbox → `publish_one`.

- [x] 합성 키움 프레임으로 실제 Kafka·MySQL·Redis 연결 검증.
- [x] Redis 실패 후 재처리·Kafka ack 후 재발행에서 ID와 가격 보존 확인.
- [x] 동시 처리 시 이벤트의 최신 순서가 전진하는지 확인.
- [x] 전체 통합 테스트 통과 후 `[Test] #33:` 커밋.

### Task 3: BE 소비 계약과 최종 확인

**Files:** `docs/quote-events.md`, `docs/examples/quote-updated.json`, `README.md`, 관련 계약 문서.
**Interfaces:** Task 1 이벤트 예시를 제공자 테스트에서 검증하고 BE 계약 테스트에 전달한다.

- [x] 토픽·key·필드·중복·역순·재연결·배포 순서·실행 명령 문서화.
- [x] Ruff, 전체 pytest(인프라 포함), 패키지·이미지 빌드 확인.
- [x] 별도 리뷰 후 `[Docs] #33:` 커밋. 실제 키움 수신 검증 여부를 명시.

## 실행 기록

- 시작: `eae902a`, `feat/#33-kiwoom-quote-events`, 작업 트리 clean.
- 결정: 기존 KIS 소비자 영향 최소화를 위해 새 이벤트는 키움에 한정한다.
- 결정: 동일 가격 새 체결도 최신 시각을 전달해야 하므로 이벤트를 발행한다.
- 결정: 단일 인스턴스 publisher라도 재전송이 가능하므로 BE는 eventId와 orderKey를 함께 검증한다.

- Task 1 완료: 새 동작 테스트 RED(4 실패) → GREEN(5 통과). 전체 인프라 테스트 97 통과.

- Task 2 완료: 실제 Kafka·MySQL·Redis + 합성 공급자 소켓으로 복구/재발행 확인. 전체 99 통과.
- 테스트 수정: Redis의 Z와 이벤트의 +00:00은 같은 UTC 시각이므로 파싱 후 비교한다.

- Task 3 완료: BE 계약·합성 예시·중복/역순/복구/배포 순서 문서화.
- 별도 리뷰의 P2 수정: 지연 Redis와 구독 전 발행의 공백을 피하도록 DB 기준 재연결 스냅샷을 명시.
- 별도 리뷰의 P2 수정: 유효한 Decimal 지수/소수 표기를 정수 문자열로 정규화. 새 테스트 2개 RED → GREEN.
- 별도 리뷰의 예시 ID 검증 공백도 보강. 미해결 리뷰 지적 없음.
- 최종 검증: 실제 로컬 MySQL·Redis·Kafka를 포함한 pytest 102 통과, skip 없음.
- Ruff check/format, git diff --check, uv build --offline, Docker issue33-local 빌드 통과.
- 기존 FastAPI/Starlette의 httpx 사용 deprecation warning 1건은 이번 변경과 무관하게 남음.
- 실제 키움 인증·장중 수신 및 운영 처리량, BE SSE/FE 검증은 수행하지 않음. 공급자 소켓은 합성 입력.
- 추가 운영 선택: 가격이 같은 최신 체결도 전달하므로 이벤트량이 체결량에 비례한다. 성능 상한은 별도 측정 필요.
- 로컬 커밋만 남기고 사용자 지정 브랜치를 유지한다. push·PR·merge는 수행하지 않는다.

## 실수신 후속 수정

- 사용자 무출력 제보 조사: 실제 0B 수신은 성공했으나 9081=`KRX`를 기존 파서가 거부.
- 공식 명세/실제 프레임을 근거로 `KRX`만 허용하도록 수정. 회귀 테스트 RED 2개 → 전체 GREEN 108개.
- 2026-12-08 16:21:48 KST 실제 모의 서버 신규 시세 1건으로 DB·Redis·Outbox·Kafka까지 일치 확인.
- 상세 증거와 단건 검증 한계는 `docs/quote-events.md`에 기록. 인증키·원문 캡처는 커밋하지 않음.
