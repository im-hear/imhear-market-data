# KIS 시장 데이터 수집 및 저장 (#18)

## 범위와 상태

KIS 체결 → 원문 캡처 → Kafka → MySQL 원천 저장까지 담당한다.
현재가·차트·모의체결의 입력을 확보하는 Worker이며 주문은 호출하지 않는다.
Redis 최신가, 분봉, 급등락, Outbox와 성능 비교 실험은 후속 이슈의 범위다.
기존 보류 v1의 파서·수집기·발행 코드를 필요한 범위에서 재사용했다.

사용자 지시에 따라 main에서 분기했다. 로컬 커밋만 수행하며 push/PR은 별도 승인이 필요하다.

## 실행

VS Code에서 이 저장소를 열고 Python 인터프리터로 `.venv/bin/python`을 선택한다.
IntelliJ도 Python 환경을 지원하도록 설정하면 실행할 수 있지만 이 Python 저장소는 VS Code로 시작한다.
Git 커밋 작성자, Git 원격 인증, VS Code 로그인, GitHub MCP 인증은 각각 별개다.
KIS 문서 검색 MCP는 API 키 없이 개발 중 공식 예제를 확인하는 도구이며 Worker 런타임에는 없다.

```bash
uv sync --frozen
# .env가 없는 경우에만 복사한 뒤 로컬 편집기로 키 입력
cp -n .env.example .env
mkdir -p var
# 기존 로컬 데이터 볼륨 유지; down -v는 실행하지 않는다.
docker compose -f compose.pipeline.yaml up -d
uv run market-data --env-file .env init --dataset live-paper
```

`.env`의 KIS_ENV는 `paper` 또는 `real`을 명시한다. 생략·오타면 중단한다.
App Key/Secret은 그 환경에서 발급한 쌍이어야 한다. 계좌번호·주문 권한은 이 기능에 필요 없다.
KAFKA_BOOTSTRAP_SERVERS와 MYSQL_*는 로컬 compose 연결값이다.
`.env`는 `--env-file .env`로 명시할 때 로드하며, 이미 설정된 셸 변수가 우선한다.
키/Secret/토큰을 채팅·커밋·로그에 넣지 않는다.

터미널 1:

```bash
uv run market-data --env-file .env consume --dataset live-paper --group ingestion-paper-v1
```

터미널 2 (장중, 파일명은 매 실행마다 새로 지정):

```bash
uv run market-data --env-file .env collect --symbols 005930 --capture var/paper-session-001.jsonl
```

처음에는 1종목, 코드상 최대 10종목을 허용한다. 이는 계정별 공식 구독 한도를 보장하는 값이 아니다.
실전은 KIS_ENV=real과 live-real topic/group을 함께 사용한다.
수집과 저장은 HTTP 서버와 별도 프로세스다. import나 FastAPI 기동은 구독을 시작하지 않는다.

## 원천 계약

- 대상: 국내주식 KRX, 6자리 종목, H0STCNT0. NXT/통합/계좌 체결통보는 범위 밖.
- JSON camelCase, schemaVersion=1, market=KRX, dataset=live-paper/live-real/replay-소문자식별자.
- eventTime: KIS BSOP_DATE + STCK_CNTG_HOUR의 한국 시간을 UTC로 변환.
- receivedAt: 수집기 수신 시각. 거래 없는 구간에 체결을 만들지 않는다.
- price: 정수 원화의 십진 문자열, 0 초과~999999999999. volume: 개별 체결 수량,
  cumulativeVolume: 당일 누적 수량. 누적 수량을 개별 거래량으로 더하지 않는다.
- rawFields: 46/47개 원천 필드 전체 보존. 의미를 검증해 사용하는 값은 종목·영업일·시각·가격·수량이다.
  전일 대비 부호/등락률 등 나머지 필드는 아직 서비스 계산에 사용하지 않는다.
- eventId: dataset, market, symbol, eventTime, cumulativeVolume의 SHA-256.
  수신 시각을 제외하므로 동일 캡처 재발행에서 유지된다.
- 동일 ID/같은 내용: 중복으로 처리. 동일 ID/다른 원천 내용: 충돌로 중단하고 조사.
  KIS가 이를 유일 ID로 보증하는 것은 아니다. 재접속 시 원천 변경/동시 체결 충돌 가능성을 남긴다.
- Kafka topic: imhear.{dataset}.ticks.v1, key: symbol. 초기 3 partitions, 단일 로컬 broker.
  파티션 수 변경은 종목 순서에 영향을 주므로 운영 중 임의 변경하지 않는다.
- MySQL ingestion_ticks: 원천 payload, 시각, 가격/수량, fingerprint 저장.
  ingestion_migrations에 SQL checksum 기록. 기존 보류 v1 테이블을 덮어쓰지 않는다.

## 장애와 복구

체결당 DB 트랜잭션 하나를 커밋한 뒤 해당 Kafka 메시지 offset을 동기 확정한다.
DB 실패/충돌/잘못된 메시지는 offset을 넘기지 않고 Worker를 종료한다.
DB 커밋 후 offset 실패면 재시작 시 재수신될 수 있으며 DB 유일성 제약으로 중복을 막는다.
현재 저장 단계에는 필수 Redis/파생 저장이 없으며, 후속 단계에서 계약을 확장해야 한다.

수집기는 구독 ACK 제한 시간, heartbeat pong, 제한된 재접속/backoff와 재구독을 구현한다.
원문을 flush/fsync한 뒤 Kafka에 발행한다. Kafka는 idempotent producer, acks=all,
30초 delivery timeout, 제한된 버퍼를 사용한다. 지속 발행 실패는 종료해 무한 적체를 피한다.
캡처는 인증/구독 제어 메시지를 제외하고 시세 원문만 기록한다.

캡처 파일의 sessionStart, connectionGap, frame과 시각을 함께 확인한다.
프로세스 비정상 종료는 마지막 frame 이후부터 다음 세션까지의 공백 가능성으로 취급한다.
재접속 성공이나 다음 체결 수신은 공백 복원을 의미하지 않는다. recovery는 unverified로 남긴다.
디스크 용량을 감시하고 세션별 캡처를 보관한다. 디스크 장애/수신 전 단절의 무손실은 보장하지 않는다.

Kafka 발행 실패 이후, 같은 환경의 캡처를 다시 발행할 수 있다:

```bash
uv run market-data --env-file .env republish-capture --capture var/paper-session-001.jsonl
```

재발행은 원래 live dataset과 ID를 유지한다. 부하 실험과 달리 실제 원천 복구 작업이다.
기존 데이터를 정정하거나 다른 환경에 복사하지 않는다. 깨진 마지막 줄/잘못된 프레임은 중단하며
조용히 건너뛰지 않는다. 원본을 보존하고 정상 구간을 별도 파일로 추출해 조사 후 재발행한다.
Kafka의 poison message는 topic/partition/offset 원문을 관리 도구에서 보존해 조사하고,
원인 수정 후 같은 group을 재시작한다. 임의 offset 이동으로 유실을 숨기지 않는다.
Kafka retention이나 캡처 보존기간이 지난 구간은 복구 가능성을 별도 확인해야 한다.

## REST 조회와 공백 보정 한계

```bash
uv run market-data --env-file .env daily --symbol 005930 --start 2026-12-01 --end 2026-12-03 --output var/daily-001.json
# 실전 환경에서 지원 확인 후 사용
uv run market-data --env-file .env stock-info --symbol 005930 --output var/info-001.json
```

일봉은 KRX 원주가, 양끝 날짜 포함, 최대 90일 창·100행 제한의 단일 조회다.
응답 원문과 환경/종목/조회범위/fetchedAt을 JSON 파일에 저장한다. fetchedAt은 시세 기준 시간이 아니다.
정규화한 차트 데이터·DB 적재·장기 이력 페이지 탐색은 후속 단계에서 계약을 정한다.
빈 응답은 거래가 없는 날을 0원 봉으로 바꾸지 않는다.
종목기본조회는 실전 환경만 허용한다. 모의 지원은 검증되지 않아 자동 우회하지 않는다.

일봉은 개별 체결이나 정확한 1분봉을 복원하지 못하므로 실시간 원천 topic에 넣지 않는다.
수집 공백 전체를 복원했다고 표시하지 않는다. REST 토큰은 프로세스 내 재사용하고 조회 간 1초를 둔다.
계정 전체 호출량 제한·프로세스 간 토큰 캐시/갱신 조율은 별도 운영 과제다.
짧은 간격의 CLI 재실행은 토큰 발급 제한에 걸릴 수 있다. 오류 시 즉시 반복 실행하지 않는다.

## 검증

```bash
uv run ruff check .
uv run ruff format --check .
uv run pytest
# 테스트용 로컬 compose에만 연결. 운영 DB/공유 broker에 실행하지 않는다.
MYSQL_PASSWORD=local-development-only PIPELINE_INTEGRATION=1 uv run pytest
uv build
```

단위 테스트와 실제 로컬 Kafka/MySQL 테스트를 구분한다. 통합 테스트는 고유 replay namespace를 사용하며
테스트 topic/행은 삭제하지 않고 남긴다. 무작위 데이터셋으로 기존 시세와 섞이지 않게 한다.
Consumer의 parseMs, dbMs, receivedToStoredMs, offsetCommitMs, duplicates를 출력한다.
저장 완료 시각과 offset 확정 시간을 분리해 DB 병목에 Kafka 대기시간이 섞이지 않게 한다. 부하 실험 전 기준 측정에 활용한다.
현재는 처리량 개선이나 운영 p95를 주장할 측정이 없으며, 프로세스 강제 종료 실험은 후속 검증 이슈다.

현재 미검증: 실제 KIS 장중 체결 → Kafka → MySQL 전 구간, 계정별 구독/호출 제한,
종목기본정보 REST(실전 전용), 수시간 이상 운영, 원천 식별자의 재접속 전후 유일성.
과거 일봉 REST·WebSocket 인증/구독·heartbeat 및 로컬 2인 Consumer 기본 rebalance는 아래 추가 검증에서 확인했다.
장중에 환경·종목·수신 건수·원천 시각·DB 건수·공백을 확인해야 #18이 완료된다.
키가 들어 있는 로컬 .env는 수정하거나 커밋하지 않는다.

## 공식 근거

2026-12-03 KIS Code Assistant 기동·9개 도구·현재가 문서 검색 확인.
아래 공식 예제에서 체결 필드와 REST TR/파라미터를 확인했다.

- [KRX 실시간체결](https://github.com/koreainvestment/open-trading-api/blob/main/examples_llm/domestic_stock/ccnl_krx/ccnl_krx.py)
- [기간별 시세](https://github.com/koreainvestment/open-trading-api/blob/main/examples_llm/domestic_stock/inquire_daily_itemchartprice/inquire_daily_itemchartprice.py)
- [주식기본조회](https://github.com/koreainvestment/open-trading-api/blob/main/examples_llm/domestic_stock/search_stock_info/search_stock_info.py)
- [인증·WebSocket 예제](https://github.com/koreainvestment/open-trading-api/blob/main/examples_user/kis_auth.py)

공식 예제는 변경될 수 있다. 문서 검색 성공은 실제 API 연동 검증을 대신하지 않는다.
공식 예제의 WebSocket ws 전송 제약도 남아 있으며 TLS 연결로 검증했다고 주장하지 않는다.

### 로컬 검증 결과 (2026-12-03)

- KIS Code Assistant: initialize / 도구 9개 / 문서 검색 통과.
- Python 3.13: 통합 모드 pytest 23 passed, skipped 0.
- MySQL 8.4 / Kafka 3.9.1: 중복·충돌·역순 저장, DB 커밋 후 offset 미확정 재시작 확인.
- Ruff check / format 통과, wheel·sdist 빌드 통과.
- Docker 이미지 `imhear-market-data:issue18-local` 빌드와 컨테이너 CLI 도움말 실행 통과.
- 독립 리뷰 후 저장 지연/offset 지연 분리와 승인키 응답 크기 제한 회귀 테스트 통과.
- 기존 FastAPI TestClient의 Starlette/httpx deprecation warning 1건 존재. 테스트 실패는 아니다.
- 실제 KIS 키를 사용하는 장중·REST 호출과 원격 CI는 이번 검증에 포함하지 않았다.


### 추가 검증 (2026-12-03 22시대 KST)

사용자가 실제 계정 조회 및 가능한 미완료 검증을 요청한 뒤 수행했다.

| 대상 | 조건 | 결과와 한계 |
| --- | --- | --- |
| 실제 과거 일봉 REST | paper, 005930, 2026-12-01~02 | 성공, 2행 반환. 날짜 20261201/20261202 확인 |
| 실제 WebSocket | 승인키 발급, H0STCNT0/005930 구독, 35초 관찰 | 승인 성공, heartbeat 3회 응답, 체결 0건 |
| 실제 구현 수집기 실행 | collect 함수, paper/005930, 45초 제한 | subscription_ack count=1, 세션 캡처 1건, 체결 0건. 제한 시간에 종료 |
| 로컬 연속 저장 | 별도 replay namespace, 3종목, 초당 10건, 120.01초 | 전송 1200건 = 저장 1200행 = 거래량 합 1200 |
| Consumer 재할당 | 동일 group에 A 시작, 30초에 B 추가, 80초에 B 종료 | A [0,1,2] → [2] → [0,1,2], B [0,1] 확인 |

- 검증 원문·요약: 로컬 `var/verification-20261203/` (Git 제외, 키·토큰 저장하지 않음).
- 실제 REST 결과: `daily.json`. 원천 체결 테이블에 일봉을 넣지 않았다.
- 합성 데이터셋: `replay-observe-d7c331f75305`. Workbench에서 조회할 수 있다.
- 종료한 Consumer B는 subprocess terminate로 종료했다. 테스트 프로세스는 모두 정리했다.
- 2분 검증은 장기간 운영·성능 상한·무손실 보증이 아니다. 장외 체결 0건을 장중 검증 완료로 표시하지 않는다.
- 실제 계정의 호출/구독 상한에 도달시키는 부하 요청은 수행하지 않았다.

[개선 후보와 기록 양식](pipeline-improvement-log.md) · [MySQL Workbench 조회 안내](mysql-workbench.md)
