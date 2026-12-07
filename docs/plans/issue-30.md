# #30 키움 시장데이터 전환 계획

## 목표와 설계

사용자가 승인한 범위는 DATA 로컬 구현이다. 기준 develop=e2de4a2,
브랜치 refactor/#30-kiwoom-market-data. 다른 저장소, 원격 이슈/PR, CD는 수정하지 않는다.

기존 KIS 이력과 복귀 경로는 보존하고 키움 adapter를 추가한다.
전면 교체보다 기존 검증 경로의 회귀를 줄이며, 범용 provider framework는 만들지 않는다.
새 live namespace는 live-kiwoom-paper/real이며 기존 live-paper/real은 KIS다.
기존 dataset 포함 DB PK·이벤트 ID·캐시·topic을 재사용하므로 SQL 변경이 필요 없다.
wire 필드·schemaVersion=1은 유지하지만 새 dataset/source는 소비자 허용 목록 확장이 필요하다.
키움 원문 JSON은 rawFields의 단일 canonical JSON 문자열로 보존한다.
KRX만 지원하고 영업일은 실행자가 명시한다. 날짜 rollover에는 수집을 중단한다.
REST 봉은 체결로 변환하지 않는다. 수정주가는 사용하지 않는다.

## 구현 순서

- [x] 공통 namespace/출처: settings, ticks, broker, processing, chart, processing_cli.
  기존 ID/직렬화 보존·KIS/키움 격리·혼합 봉 거부 테스트 후 구현.
- [x] 키움 REST adapter: kiwoom_rest.py. 인증·bounded HTTP·pagination·조회 API.
  MockTransport로 토큰 재사용·오류·페이지 반복·상한·종목 불일치 검증.
- [x] 키움 파서/수집: kiwoom_ticks.py, kiwoom_collector.py.
  signed 가격/수량·날짜·시장·다건·ACK·PING·재접속·캡처 테스트 후 구현.
- [x] CLI/REST snapshot 연결: provider 명시 선택, 영업일, 재발행 provider 검증,
  기존 저장 함수 활용. 실제 외부 연결 없는 계약/회귀 테스트.
- [x] docs/kiwoom-migration.md: 실행·소비 계약·BE/FE/AGENT 후속·제약.
  Ruff/pytest/build 및 가능한 로컬 통합 테스트. 실호출은 별도 증거 없이 완료 처리하지 않는다.

## 검증 초점

DB commit 뒤 offset, Redis 복구, 동일 ID 다른 내용 충돌은 기존 구현을 유지한다.
서명 부호·같은 초 누적량·자정·페이지 경계 중복·토큰 실패·재접속 실패를 검사한다.
키·토큰·제공자 오류 원문은 로그/캡처에 넣지 않는다. 응답 크기/페이지/재시도는 상한을 둔다.

## 작업 기록

- 초기: develop 작업 트리 깨끗함. #30은 사용자 생성 Refactor 이슈로 확인.
- 구현/검증 결과는 완료 후 아래에 기록한다.

- 완료: provider별 namespace/source, REST adapter, 체결/REST 정규화, WebSocket,
  CLI·snapshot Worker 연결. 모든 작업은 DATA에 한정.
- 설계 보완: 휴장일에도 반환된 가장 최근 거래일의 분봉을 보존한다.
  최신순 페이지와 해당 거래일의 경계를 검사하며 거래일을 달력으로 추정하지 않는다.
- 자동 검증: pytest 73 passed / 9 skipped. Ruff check·format, git diff --check 통과.
  uv build wheel/sdist 성공. CLI collect/rest_snapshot help 실행 성공.
- 독립 읽기 전용 리뷰: 확정적인 중요 결함 없음. 같은 73/9 테스트 결과 확인.
- 미검증: Docker daemon socket이 없고 Docker 앱도 없어 MySQL/Redis/Kafka 통합
  테스트 9개 제외. Docker 이미지 빌드·실제 키움 인증·장중 수신 미실행.
- 다음 검증: Docker 인프라 준비 후 PIPELINE_INTEGRATION=1로 테스트 실행,
  키움 모의 키와 허용 IP 설정 후 실제 REST 및 장중 WebSocket 수신 확인.
- 다른 저장소의 후속 계획은 ../kiwoom-migration.md 참고. #30 전체 완료·이슈 종료 아님.

## Docker 실행 후 추가 검증 (2026-12-07)

- 사용자가 기존 imhear-data-v1을 실행한 뒤 검증했다. MySQL/Redis healthy, Kafka Up.
- REST snapshot 실제 DB 저장·재저장·tick 분리 테스트 1개 추가.
- `PIPELINE_INTEGRATION=1 MYSQL_PASSWORD=local-development-only .venv/bin/pytest -q`: 83 passed, 제외 없음.
- Ruff check/format 통과. `docker build -t imhear-market-data:issue30-local .` 성공.
- 이전 기록의 Docker 미검증 상태는 해소됐다. 실제 키움 인증·장중 수신은 여전히 미검증.
- 테스트는 고유 replay namespace를 사용하며 실제 키움 키를 읽거나 호출하지 않았다.

## 사용자 요청 확장: 일봉 저장 (2026-12-07)

- 기간별 실제 차트 요구(CHART-016)를 위해 DATA에 일봉 저장 경로를 추가한다.
- 새 002 migration, 비수정 일봉 정규화, 원문 유지, 중복/역순/동일시각 충돌 계약 적용.
- daily --store 및 기존 JSON daily-import 지원. 스케줄/확정봉/소비 API는 후속.
- Notion 전체 ERD는 MVP 논리 초안(Proposed). 전체 도메인 구축은 이번 범위 밖이다.
- 실제 MySQL에서 migration 재실행, 중복/정정/역순/배치 rollback 검증 통과.
- 사용자 일봉 JSON의 5행을 live-kiwoom-paper에 적재. 외부 API 추가 호출 없음.
- 최종 전체 통합 테스트 92 passed, 제외 없음. Ruff check/format 및 wheel/sdist 빌드 통과.
