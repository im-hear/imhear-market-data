# 뉴스 수정 이벤트의 검색 근거 분리 · #36

## 목적·선택

같은 기사에 연결된 모든 종목의 수정 이벤트에서 수정 감지 검색어·요약이 복제되는 오류를 고친다.
기존 v1 평면 필드 전체를 v2로 교체하는 방법은 소비자·토픽 전환이 필요하다.
이번에는 v1의 기존 타입·토픽·ID를 유지하고 검색 근거 배열과 수정 감지 필드를 추가한다.
기존 searchQuery/summary/raw는 같은 종목의 최신 검색 스냅샷만 나타내는 호환 필드로 확정한다.

## 계약과 경계

- 기사 공통 제목·URL·발행 시각·수집 시각·내용 해시·버전은 현재 확정한 기사 레코드에서 가져온다.
- searchMatches는 해당 이벤트 symbol에 연결된 모든 검색어의 최신 저장 스냅샷이다.
- 각 검색 근거의 collectedAt/contentHash는 관측 당시 값이다. 이전 요약을 새 기사 버전의 요약으로 표시하지 않는다.
- changeDetectedBy는 해당 기사 버전을 처음 저장한 symbol/searchQuery/collectedAt이며 기사와 함께 보존한다.
- 과거 레코드에 감지 근거가 없으면 null이며 다른 필드로 추정하지 않는다.
- 종목별 대표 호환 필드는 스냅샷 수집 시각의 최댓값, 동률은 query_hash 최댓값을 사용한다.
- 기사 payload에 검색어·검색 패시지·검색 raw를 새로 저장하지 않는다. 기존 행은 이벤트 조립 시 공통 필드만 읽는다.
- 검색 스냅샷 누락은 다른 종목의 값으로 채우지 않고 페이지 트랜잭션을 롤백한다.
- 기존 Outbox와 Kafka 이벤트는 재작성/재발행하지 않는다. PostgreSQL 전환·본문·LLM·BE 소비자는 이번 범위 밖이다.

## 구현·검증 계획

- [x] 실제 MySQL에서 두 종목 수정·복수 검색어·늦은 새 연결·기존 payload·스냅샷 누락을 테스트로 재현한다.
- [x] events.py에 순수 계약 조립 함수를 두고 storage의 기사 저장·검색 근거 조회와 연결한다.
- [x] 같은 테스트와 전체 pytest·Ruff·패키지 빌드를 검증한다.
- [x] 합성 100건의 저장/재생·2종목 수정 지연을 같은 환경에서 전후 측정한다.
- [x] 이벤트 계약·호환 조건·검증 근거를 문서화하고 한글 형식으로 커밋한다.

성능 제안 예산: 100건 신규/재생 p95 2,000ms, 2종목 연결 기사 100건 수정 p95 3,000ms,
Kafka 발행 대기 중 원천 저장 5/5 성공·1초 이내. 운영 SLA가 아닌 로컬 회귀 검사 기준이다.

## Isolation decision

NewsStore uses an idle dedicated connection at READ COMMITTED. Article row locks serialize revisions. A two-connection regression proved REPEATABLE READ misses an association committed after an earlier article read; a range-locking workaround blocked unrelated inserts. The chosen session scope preserves the page transaction without changing other workers or MySQL global defaults.
