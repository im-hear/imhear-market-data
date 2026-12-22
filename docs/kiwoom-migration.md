# 키움 시장데이터 전환 (#30)

## 범위와 현재 상태

DATA만 구현한다. 기존 KIS 경로는 검증·복귀를 위해 보존한다.
키움은 `MARKET_PROVIDER=kiwoom`으로 명시적으로 선택한다.
주문·계좌 API는 이 adapter에 없으며 알림 정책은 변경하지 않는다.
BE/FE/AGENT는 아직 새 출처를 지원하지 않으므로 서비스 전환 완료가 아니다.

## 설정 및 실행

DATA 디렉터리에서 실행한다. 추적하지 않는 `.env`에 아래 변수만 설정한다.
실제 키는 문서·Git·대화에 넣지 않는다. 기존 KIS 변수는 보존해도 된다.

```dotenv
MARKET_PROVIDER=kiwoom
KIWOOM_ENV=paper
KIWOOM_APP_KEY=
KIWOOM_APP_SECRET=
```

키움 모의 키를 발급하고 실행 PC/서버의 외부 IP를 키움에 등록한다.
기존 `.env.example`의 MySQL·Redis·Kafka 연결 설정도 필요하다.
키가 비어 있거나 environment가 빠지면 오류로 중단한다. real로 자동 전환하지 않는다.
셸에 이미 설정된 환경변수는 `.env`보다 우선한다.

```bash
uv sync --frozen
# 아래 인프라 명령은 Docker 엔진이 실행 중일 때만 사용한다.
docker compose -f compose.pipeline.yaml up -d --wait mysql redis kafka

# 기존 DB 스키마 그대로 별도 dataset 사용. 초기화는 최초 한 번.
uv run market-data --env-file .env init --dataset live-kiwoom-paper
uv run market-process --env-file .env --dataset live-kiwoom-paper init

# REST 현재가·최근 제공 거래일 1분봉 저장 (기본 반복 간격 120초, --once는 한 번)
uv run python -m imhear_market_data.rest_snapshot --env-file .env --symbols 005930 000660 --once

# 종목 정보, 코스피 목록, 일봉을 새로운 파일로 저장
uv run market-data --env-file .env stock-info --symbol 005930 --output /tmp/kiwoom-stock.json
uv run market-data --env-file .env stock-list --market 0 --output /tmp/kiwoom-kospi.json
uv run market-data --env-file .env daily --symbol 005930 --start 2026-12-01 --end 2026-12-07 --output /tmp/kiwoom-daily.json

# 영업일은 예시다. 실행자가 확인한 수집 당일 날짜로 교체한다.
uv run market-data --env-file .env collect --symbols 005930 000660 --business-date 2026-12-07 --capture /tmp/kiwoom-20261207.jsonl
```

수집과 소비는 각각 별도 터미널에서 실행한다. 수집기는 정상 시 무기한 실행된다.

```bash
uv run market-data --env-file .env consume --dataset live-kiwoom-paper --group raw-kiwoom-paper
uv run market-process --env-file .env --dataset live-kiwoom-paper consume --group processing-kiwoom-paper
uv run market-process --env-file .env --dataset live-kiwoom-paper outbox
uv run market-process --env-file .env --dataset live-kiwoom-paper quote --symbol 005930
uv run market-process --env-file .env --dataset live-kiwoom-paper bars --symbol 005930 --start 2026-12-07T00:00:00+00:00 --end 2026-12-07T00:05:00+00:00 --interval-minutes 5
```

캡처 재발행은 동일 dataset·eventId로 저장 누락을 복구하는 명령이다.
새로운 시세로 시간을 바꾸지 않는다. 실시간 소비·알림 상태에 영향을 주므로 운영에서
무계획 실행하지 않는다. 원래 기록된 receivedAt·businessDate로 재해석한다.

```bash
uv run market-data --env-file .env republish-capture --capture /tmp/kiwoom-20261207.jsonl
```

## 계약과 저장 격리

| 항목 | 기존 KIS | 키움 |
| --- | --- | --- |
| live dataset | live-paper / live-real | live-kiwoom-paper / live-kiwoom-real |
| 원천 topic | imhear.{dataset}.ticks.v1 | 동일 규칙, 다른 dataset |
| 파생 topic | imhear.{dataset}.derived.v1 | 동일 규칙, 다른 dataset |
| Redis | imhear:quote:v1:{dataset}:{symbol} | 동일 규칙, 다른 dataset |
| source | kis-ticks / kis-rest-price / kis-rest-minute | kiwoom-ticks / kiwoom-rest-price / kiwoom-rest-minute |

기존 테이블의 PK와 이벤트 ID는 유지한다. 일봉 저장을 위해 `002_rest_daily.sql`로
`market_rest_daily_bars`를 추가한다. REST 초기화가 체크섬을 검증하며 순서대로 적용한다.
기존 `001_*.sql`, 기존 KIS ID·fingerprint·원문은 변경하지 않는다.
`replay-kiwoom-*`은 키움 합성 검증 namespace로 예약한다. replay는 sample 상태를 유지한다.

Tick JSON 필드와 schemaVersion=1은 유지하지만 **dataset/source 값의 허용 범위가 확장된다.**
기존 소비자의 정규식·enum 검증은 새 값을 거부할 수 있다. 별도 topic에서 검증하고
소비자 지원을 먼저 배포한 뒤 active dataset을 바꾼다.
`rawFields`는 KIS에서는 원래 문자열 배열, 키움에서는 canonical JSON 문자열 하나를 담는 배열이다.
rawFields를 KIS 위치 기반으로 해석하는 소비자는 변경해야 한다.

- 체결: 가격은 양의 정수 원화 문자열, 체결량은 절댓값 정수(주).
  원래 매수/매도 부호와 모든 체결 필드는 rawFields에 보존한다.
- eventId: dataset/market/symbol/eventTime/cumulativeVolume 해시.
  같은 ID·다른 원문은 기존 충돌 처리로 중단한다. 거래소 고유 체결 ID가 아니므로
  공급자 정정·누적량 리셋의 완전한 판별을 보장하지 않는다.
- 0B 시간은 HHmmss다. 영업일은 실행자가 확인해 지정하며 원문 날짜처럼 표현하지 않는다.
  수집 세션과 캡처에 `businessDate`/`dateBasis=operator-confirmed`를 남긴다.
  수신 한국 날짜가 바뀌거나 체결이 미래라면 중단한다. 자동 거래일 추정은 하지 않는다.
- KRX만 수신한다. NXT/SOR 코드나 KRX 외 거래소 응답은 거부한다.
- 실시간 분봉·Outbox의 source는 dataset에서 결정한다. 서로 다른 출처의 봉을 합치지 않는다.
- REST 현재가는 정확한 체결시각이 없어 eventTime=null. receivedAt은 조회 완료 시각이다.
  chartAsOf는 마지막 제공 분봉 시작 시각이다. REST 조회는 fresh 체결이 아니다.
- REST 분봉은 provider OHLCV와 0 거래량을 보존한다. 최신 제공 거래일의 관측 봉만 저장하며
  휴장·누락 봉을 만들지 않는다. 원본 응답 페이지는 quote payload에 보존한다.
- REST 봉 version은 내용 해시이며 크기로 수정 순서를 판단할 수 없다.
  tick 집계 version은 기존 증가 방식이다. 두 값을 같은 방식으로 비교하지 않는다.
- 일봉은 비수정주가 원문 JSON을 유지하고 `daily --store`로 정규화한 OHLCV를 DB에도 저장한다.
  기존 JSON 전용 실행은 호환 유지한다. 자세한 저장 계약과 Workbench SQL은 [일봉 저장](daily-storage.md)을 참고한다.

## 제한과 복구

- REST client 안에서 인증과 조회를 1.1초 간격으로 직렬화한다. 프로세스 간 제한은 아니다.
  여러 Worker나 주문 서버가 같은 키를 쓰면 계좌 전체 호출량·세션 사용을 별도로 조율해야 한다.
- 조회의 HTTP 429/5xx·전송 오류는 최대 3회 시도한다. 인증 발급과 API 업무 오류는
  무조건 재시도하지 않고 중단한다. 만료시각은 한국 시간으로 해석해 60초 앞서 갱신한다.
- HTTP/WS 프레임은 1 MiB, 조회는 최대 20페이지·20,000행이다. 연속키 반복/상한 초과는
  부분 성공으로 저장하지 않는다. 차트 페이지는 최신순을 검증하고 필요한 거래일/범위에서 멈춘다.
- 실시간은 1~10개 종목, LOGIN/REG ACK deadline 15초, 수신 대기 90초,
  연속 연결 시도 한도는 기본 10회다. REG 승인 뒤 REAL 상태에서 받은 SYSTEM 코드
  `R10001`은 세션 종료로 처리한다. 원문은 남기지 않고 `connectionGap`에 사유와
  시도 번호, `recovery=unverified`를 기록한다. 재시도는 2초부터 최대 30초까지
  지수 백오프 후 LOGIN과 REG를 다시 수행한다. 같은 연결에서 첫 Kafka 전달 성공 후
  60초 이상 지나 다시 전달에 성공해야 실패 횟수를 초기화한다. 구독 승인이나 PING만으로는
  초기화하지 않는다. 누락된 체결을 자동 백필하지 않으므로 공백은 별도로 대조한다.
- 인증·구독 거부, 미확인 SYSTEM 코드, 잘못된 체결은 중단한다. 세션 종료가 반복되면
  같은 키로 실행한 다른 수집기 유무를 확인한다. 종료 코드만으로 원인을 단정하지 않는다.
- 수신 원문은 Kafka 발행 전에 flush/fsync한다. 발행 실패는 중단하고 캡처 재발행으로 복구한다.
  DB commit 뒤 offset, Redis 최신값 정렬·MySQL 복구는 기존 경로를 사용한다.
- REST Worker는 기존처럼 오류 시 중단한다. 자동 재시작 supervisor/CD는 이번 범위 밖이다.
- REST와 tick 경로는 각각 독립 테이블이다. 동일 데이터의 이중 합산을 하지 않는다.

복귀: 키움 Worker를 종료하고 소비자 active dataset을 기존 KIS로 되돌린 뒤
`MARKET_PROVIDER=kis`, `KIS_ENV=paper`로 기존 Worker를 실행한다.
과거 캐시만으로 신선한 시세라고 판단하지 않는다. 키움 이력·KIS 이력은 삭제하지 않는다.

## 다른 저장소의 후속 작업

종목 상세의 실시간 현재가 전달은 [#33 최신가 이벤트](quote-events.md)에 추가했다.
시장 체결 시세 전달이며 사용자 주문 체결 처리는 포함하지 않는다.

- **BE / 정주연:** MarketService source 허용 목록·REST null 시각·분봉 처리,
  MARKET_DATASET과 RedisMysqlPipelineStore 조회 namespace, 계약 테스트.
- **FE / 정주연:** source/dataset 검증, 종목·차트 표시와 읽기 문구,
  chartTrend의 실시간 소리 판별. REST 시세는 실시간 소리 입력으로 사용하지 않는다.
- **AGENT·Harness / 정주연:** 변경된 출처·시각·지연 상태 해석과 시세 Tool 연결 검증.
- **알림 전체 / 이종혁:** 기존 DATA alerts.py·파생 이벤트 소비, 기준가와 새 dataset 확인.
  중복 감지기 추가나 임시 알림 정책 변경은 이번에 하지 않는다.
- **주문·계좌·Trading Agent / 이종혁:** 키움 모의투자 별도 전환과 계좌 관련 FE.
- **뉴스·공시 / 이종혁, CD:** 별도 작업. 이번 브랜치에서 수정하지 않는다.

순서: DATA 격리 검증 → BE/FE 소비 계약 지원 → 실제 장중 전 구간 검증 → active dataset 전환.
현재는 DATA 구현만으로 #30 전체 이슈를 닫지 않는다.

## 공식 참고

- [키움 API 명세](https://github.com/Kiwoom-Securities/Kiwoom-REST-API/blob/main/kiwoom/_data/kiwoom_api_spec.json)
- [WebSocket 프로토콜](https://github.com/Kiwoom-Securities/Kiwoom-REST-API/blob/main/kiwoom/core/ws_client.py)
- [등록 패킷](https://github.com/Kiwoom-Securities/Kiwoom-REST-API/blob/main/kiwoom/realtime/packets.py)
- [서비스·IP 등록](https://openapi.kiwoom.com/intro/serviceInfo)

## 검증 기록

자동 테스트는 합성 입력과 MockTransport/가짜 WebSocket 기반이며 실제 키움 수신 증거가 아니다.
최종 실행 결과는 #30 계획 문서의 작업 기록에 남긴다.
2026-12-07 Docker 실행 후 실제 MySQL·Redis·Kafka에서 전체 테스트 83개 통과, 제외 없음.
REST 합성 응답의 MySQL 저장·재저장 멱등성·tick 테이블과의 분리도 확인했다.
Ruff check/format 및 Docker 이미지 `imhear-market-data:issue30-local` 빌드 통과.
실제 모의 키·허용 IP·장중 체결부터 조회까지의 연결 검증은 남아 있다.
