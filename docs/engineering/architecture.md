# Market Data 구조·처리 기준

기준일: 2026-12-08. 현재 루트 Python 모듈과 dart/news 패키지를 보존하면서 기능 변경 단위로 아래 책임을 모은다. 패키지 분리만을 위한 일괄 이동은 하지 않는다.

## 목표 배치

```text
src/imhear_market_data/
  main.py                 # HTTP bootstrap
  cli.py                  # 명령 연결, 기존 console entrypoint 유지
  market/
    providers/            # KIS·키움 등 제공자별 transport·파서
    models.py             # 정규화 이벤트·단위·시각 계약
    processing/           # 봉·집계·감지·처리 규칙
  dart/                   # 공시 client·수집 사용 사례·저장
  news/                   # 허가된 뉴스 제공자·수집 사용 사례·저장
  messaging/              # Kafka producer/consumer·Outbox relay
  persistence/            # MySQL/Redis 등 실제 공유되는 어댑터
  workers/                # 수집·처리·문서/색인 실행 수명
  core/                   # 설정·공통 오류·관측
```

- Provider payload → 검증/정규화 → 순수 처리 규칙 → 저장/이벤트 어댑터 순서로 나눈다. 처리 규칙이 증권사 필드명·HTTP client·전역 연결에 직접 의존하지 않게 한다.
- dart/news의 기능 전용 storage는 해당 패키지에 유지한다. 실제 재사용되는 연결/transaction 도구만 persistence에 모은다. 범용 BaseCollector/BaseRepository를 선제 도입하지 않는다.
- CLI/API는 입력·설정·실행 연결에 집중하고 수집/offset/재시도 규칙은 worker/use case에 둔다. import만으로 구독·스케줄러·DB 연결을 시작하지 않는다.
- 설정·pool/client를 주입하며 시작/종료·flush·마지막 checkpoint 책임을 정한다. HTTP lifespan과 별도 worker process의 수명을 구분한다.
- DATA 소유 원천 테이블의 DDL·마이그레이션·이벤트 schema를 이 저장소가 관리한다. backend는 읽기 계약을 소비하고 해당 테이블에 JPA 자동 DDL이나 중복 migration을 적용하지 않는다.

## 처리 보장과 운영

- at-least-once 재처리를 기본으로 설계하고 DB 고유 키·멱등 처리로 중복을 방지한다. 외부 DB/Redis까지 Kafka exactly-once가 확장된다고 주장하지 않는다.
- 필수 DB 저장 후 offset/checkpoint를 확정한다. 병렬 처리 시 앞선 미처리 offset을 건너 커밋하지 않는다.
- 원천 저장과 발행 정합성이 필요한 곳은 DB Outbox와 멱등 소비를 적용한다. Redis는 정렬 키로 갱신하며 권위 있는 MySQL 데이터에서 복구한다.
- 유한 retry/backoff·버퍼 상한·backpressure·실패 격리와 replay를 [예외처리 기준](error-handling.md)에 따라 설계한다. 격리됐다는 이유로 유실을 정상 처리로 표시하지 않는다.
- raw/normalized/schema version·event ID·공개/발생/수신 시각을 보존한다. 뉴스/공시 알림과 색인 consumer를 분리한다.
- 파서·집계는 고정 fixture 단위 테스트, DB/캐시/offset은 실제 의존성 통합 테스트, provider는 제한된 계약/읽기 검증으로 나눈다. [성능 기준](performance.md)으로 burst·lag·메모리·복구를 확인한다.

## 현재 파일의 점진적 이동 예

- kiwoom_*.py 및 provider REST/WebSocket → market/providers.
- ticks.py·chart.py·processing.py·alerts.py → market/models 및 market/processing.
- broker.py·processing_worker.py의 Kafka 연결/offset 책임 → messaging 및 workers.
- 실제 이동 전 기존 import·console script·Docker 실행·테스트 소비자를 확인한다. shim이 필요하면 제거 조건과 호환 기간을 명시한다.

## 도입 도구와 강제 수단

- 기존 confluent-kafka·MySQL/Redis client·Pydantic·Ruff·pytest를 우선 활용한다. 제공자별 client 교체와 프레임워크 추가는 실제 문제·호환성·성능 근거를 남긴다.
- 격리된 Docker Compose/Testcontainers 등으로 Kafka·MySQL·Redis의 commit/rollback·재연결·replay를 검증한다. 도구 선택 자체를 장애 복구 검증으로 표시하지 않는다.
- 순수 로직 fixture와 부하 재생 입력을 버전 관리하고 처리량·lag·재시도·격리 수를 수집한다. 관측 수단 추가는 기존 프로세스와 중복 실행되지 않게 연결한다.

## 공식 참고

[Kafka 전달 보장](https://kafka.apache.org/41/design/design/#message-delivery-semantics),
[Confluent Python API](https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html),
[FastAPI lifespan](https://fastapi.tiangolo.com/advanced/events/).
위 폴더 배치는 ImHear의 선택이다.
