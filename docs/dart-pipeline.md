# DART 공시 파이프라인 · #35

현재 뉴스·공시 저장은 [PostgreSQL 실행·이관 안내](documents-postgresql.md)를 따른다. 아래 과거 적재 기록은 당시 환경의 결과다.

최신 키움 develop을 기준으로 별도 구현했다. 시세 수집·FastAPI 기동과 독립된 명령으로 실행한다.

```text
OpenDART list.json / corpCode.xml
    → 검증·회사/종목 코드 보존
    → PostgreSQL 문서 + 버전별 Outbox (같은 트랜잭션)
    → 별도 Publisher → imhear.disclosures.dart.v1
                         ├ 알림 Consumer (후속)
                         └ 문서 색인 Worker (후속)
```

## 실행

`config/dart.env.example`을 추적되지 않는 `.env.dart.local`에 복사해 키와 DB 접속값을 입력한다.
키는 `DART_API_KEY`이며 기존 키움/KIS 환경과 무관하다. CLI는 지정한 dotenv만 읽고 이미 주입된 환경 변수를 덮어쓰지 않는다.

```powershell
uv sync --frozen
uv run --env-file .env.documents.local python -m imhear_market_data.dart --env-file .env.dart.local init
uv run --env-file .env.documents.local python -m imhear_market_data.dart --env-file .env.dart.local sync-corporations
uv run --env-file .env.documents.local python -m imhear_market_data.dart --env-file .env.dart.local collect --corp-code 00126380 --start 2026-12-07 --end 2026-12-07 --once
uv run --env-file .env.documents.local python -m imhear_market_data.dart --env-file .env.dart.local publish --create-topic --once
```

- `init`: DART 전용 테이블과 적용 checksum을 확인한다. 기존 시세 테이블은 변경하지 않는다.
- `sync-corporations`: 공식 회사코드 ZIP을 검증해 회사·종목 매핑을 upsert한다. 파일을 디스크에 압축 해제하지 않는다. 미상장 회사의 종목 코드는 NULL이며 영문이 섞인 6자리 종목 코드도 보존한다.
- `collect`: 기본 대상은 **코스피 전체 공시 메타데이터**다. `--once`를 생략하면 수집 완료 후 **300초(5분)** 대기하고 한국 날짜 기준 오늘과 앞선 2일을 재조회한다. 명시 날짜 백필은 `--once`로 실행한다.
- `publish`: `--once`를 생략하면 5초 간격으로 미전달 Outbox를 전송한다. Kafka 확인 응답 후에만 전달 완료로 표시한다.

공시 원천과 Outbox는 PostgreSQL에 저장하며 Redis·LLM에 직접 쓰지 않는다. 뉴스 수집은 별도 이슈 #36이다.

## 기본 대상 · 코스피 전체

기업 수 제한 없이 코스피 전체의 공시 목록 메타데이터를 저장한다. 공시 본문·첨부파일 다운로드, AI 요약·임베딩은 이번 범위에 포함하지 않는다. 이전 [50개 기업 목록](../src/imhear_market_data/dart/kospi-majors.json)은 선택적으로 사용할 수 있는 운영 예시로 보존한다. 시가총액 순위·KOSPI50 지수 구성종목이나 투자 추천 목록을 의미하지 않는다.

공식 공시검색의 `corp_cls=Y`(유가증권시장)로 일자별 전체 페이지를 읽고, 응답의 시장 구분도 확인한 뒤 모든 공시를 저장·발행한다. 기업마다 개별 호출하지 않으며 실제 요청 수는 날짜별 코스피 공시 페이지 수에 따라 달라진다. 50개 기업 제한 때도 동일한 코스피 전체 페이지를 조회했으므로 이번 확대는 그 목록 조회 요청 수를 늘리지 않는다. 현재 제공자의 시장 구분을 사용하므로 과거 상장폐지·시장 이전 종목까지 포함한 완전한 역사 데이터라고 주장하지 않는다.

일부 기업만 필요하면 JSON 형식의 파일을 `--targets`로 지정한다. 생략하면 목록을 읽지 않고 코스피 전체를 수집한다. 파일은 1~500개, 중복 없는 6자리 종목코드와 회사명이 필요하며 잘못된 설정은 DB/API 접근 전에 실패한다. 목록은 프로세스 시작 시 읽으므로 변경 후 Worker를 재시작한다. 사용자 목록은 컨테이너에 읽기 전용으로 마운트하고 `collect --targets /config/targets.json`으로 실행할 수 있다. 목록을 지정해도 조회 시장은 코스피로 제한된다.

```powershell
# 기본 코스피 전체 · 5분 대기. --corp-code는 특정 코스피 기업으로 좁힌다.
uv run --env-file .env.documents.local python -m imhear_market_data.dart --env-file .env.dart.local collect
# 운영 목록을 별도로 관리할 때
uv run --env-file .env.documents.local python -m imhear_market_data.dart --env-file .env.dart.local collect --targets config/my-dart-targets.json
```

기존 `dart:all`·개별 회사·대상 목록별 checkpoint는 보존한다. 코스피 전체는 `dart:kospi:all:all`, 개별 회사 조건은 `dart:kospi:all:{회사코드}`로 완료 기록을 분리한다. 목록 지정 시 기존 종목 집합 해시를 사용하며 순서는 해시에 영향을 주지 않는다. 범위를 확대해도 기본 조회 기간 밖의 과거 공시가 자동 백필되지는 않으므로 필요한 기간을 `--start/--end --once`로 지정한다. 기존 저장 공시를 삭제하지 않는다.

성공 로그의 `targetCount`는 목록 지정 시 기업 수이며 전체 수집은 `null`(기업 수 제한 없음)이다. `observed`는 조회한 코스피 공시 수, `selected`는 저장 대상 공시 수, `changed`는 신규/변경 저장 수다. 전체 수집에서는 `observed=selected`이며 공시가 없는 기업은 가짜 레코드로 채우지 않는다.

2026-12-09 전체 수집 전환과 실제 Docker 기동·저장·전달 결과는 [코스피 전체 수집 검증](dart-kospi-all.md)에 기록했다.

## 저장·재실행 계약

| 테이블 | 의미 |
| --- | --- |
| `dart_disclosures` | 접수번호별 최신 관측 내용·버전·최초/최종 수집 시각 |
| `dart_outbox` | 변경 버전의 불변 이벤트와 전달 상태. 재현용 원문 메타데이터 유지 |
| `dart_checkpoints` | 마지막으로 모든 페이지를 저장한 조회 기간·완료 시각 |
| `dart_corporations` | 8자리 회사코드·6자리 종목코드·회사명·원천 수정일 |

접수번호는 문자열로 보존한다. 원문 내용의 해시는 수집 시각을 제외하며, 동일 관측의 재수집은 새 버전·이벤트를 만들지 않는다. 내용 변경 시 버전을 증가시키고, 늦게 저장되는 과거 관측이 더 최근 관측을 덮어쓰지 않게 한다. 페이지 안의 잘못된 항목 하나도 조용히 건너뛰지 않는다.

공시 접수일은 원천이 날짜만 제공하므로 `publishedDate`와 `timePrecision=date`로 표시하고 `publishedAt`은 NULL로 둔다. 00시를 실제 발표 시각으로 만들어 넣지 않는다. 정정 공시는 `last_reprt_at=N`으로 함께 수집하며 새 접수번호와 제목의 정정 표시를 그대로 보존한다. 정정 전후 보고서 연결을 제목만 보고 추측하지 않는다.

각 페이지의 문서·Outbox가 함께 커밋된다. 모든 날짜·페이지를 완료한 후에만 checkpoint를 갱신한다. 실패한 실행에서는 이미 저장한 페이지가 남을 수 있지만, 재시작은 1페이지부터 다시 읽고 유일 키로 중복을 억제한다. checkpoint는 검증된 완전성 watermark나 API 페이지 커서가 아니다. DART는 검색 시점의 고정 snapshot을 보장하지 않으므로 페이지가 변하는 동안의 일시적 누락 가능성은 겹치는 날짜 재조회로 보완한다. 장기 중단·과거 정정은 명시 백필이 필요하다. 기본 최대 1,000페이지 도달 시 성공 처리하지 않고 중단한다.

이벤트의 `eventId`는 `dart:{접수번호}:{버전}`, Kafka key는 회사코드다. 발행 프로세스 잠금으로 버전 발행 순서를 보존하되 네트워크 전송 중에는 원천 저장을 막는 행·범위 잠금을 잡지 않는다. 두 DB 연결로 전송 대기 중 새 공시가 저장되는 것을 검증했다. Kafka 확인 후 DB 완료 표시 전에 종료되면 같은 ID가 재전달될 수 있다. Consumer는 eventId 중복 제거와 문서별 버전 비교를 해야 한다. 문서 삭제나 옛 버전 정리는 이번 범위에 없다.

## 장애와 Docker

HTTP timeout/5xx 등은 제한된 재시도 후 지수 간격으로 다시 실행한다. 등록되지 않은 키·IP 거부·일일 한도 등은 명시적인 실패 코드로 종료한다. 응답 본문·키가 들어간 요청 URL·traceback을 출력하지 않는다. 제한된 요청/응답 크기와 redirect 금지를 적용한다.

```powershell
docker compose --env-file .env.dart.local -f compose.pipeline.yaml -f compose.documents.yaml -f compose.dart.yaml --profile disclosures run --rm dart-collector python -m imhear_market_data.dart init
docker compose --env-file .env.dart.local -f compose.pipeline.yaml -f compose.documents.yaml -f compose.dart.yaml --profile disclosures up --build -d dart-collector dart-publisher
docker compose --env-file .env.dart.local -f compose.pipeline.yaml -f compose.documents.yaml -f compose.dart.yaml --profile disclosures logs --tail 30 dart-collector dart-publisher
```

기존 Docker 저장 위치를 바꾸지 않는다. 각 Worker는 `on-failure:3`으로 비정상 종료에 한해 제한적으로 재시작한다. 키·한도 오류를 무한 재시작해 숨기지 않는다. 두 Worker가 중지돼도 커밋된 PostgreSQL 원천·Outbox는 보존된다.

## 검증

```powershell
uv run pytest tests/test_dart.py
# 전용 *_test DB에서만 DOCUMENTS_INTEGRATION=1로 test_dart_storage.py 실행
uv run ruff check .
uv run ruff format --check .
uv run pytest
uv build
```

12월 8일 제공된 키로 삼성전자 하루 공시 3건 적재, 같은 기간 재조회 신규 변경 0건, Kafka 3건 전달 및 재실행 0건, 회사코드 120,172건 upsert를 확인했다. 실제 DB 원자성·정정·중복·전달 실패 검증은 별도 테스트 DB에서 수행했다. 실제 알림·색인·AI 요약·보고서 첨부파일 다운로드는 구현하지 않았다.

## 공식 근거

- [공시검색: 인자·접수일·정정·원문 링크·오류 코드](https://opendart.fss.or.kr/guide/detail.do?apiGrpCd=DS001&apiId=2019001)
- [공시정보 개발가이드](https://opendart.fss.or.kr/guide/main.do?apiGrpCd=DS001)
