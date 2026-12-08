# KIS REST 현재가·분봉 조회 파이프라인 (#19)

WebSocket 체결이 아직 저장되지 않은 로컬 환경에서도 실제 KIS 조회 결과를 제공한다.
주문·계좌 API는 호출하지 않는다. 체결 수집·Kafka·가공 Worker와 별도 프로세스다.

## 실행

market-data 폴더에서 실행한다. `.env`의 KIS_ENV·APP KEY·Secret을 사용하며 출력하지 않는다.
아래 DB 비밀번호는 로컬 Compose 전용 기본값이다.

```powershell
docker compose -f compose.pipeline.yaml up -d --wait mysql redis kafka
$env:MYSQL_PASSWORD = 'local-development-only'
.venv\Scripts\python.exe -m imhear_market_data.rest_snapshot --env-file .env --symbols 005930 000660
```

기본 120초마다 조회하며 한 프로세스에서 인증 토큰과 호출 간격을 공유한다.
`--once`는 1회만 저장하고 종료한다. 오류 시 원문·키를 출력하지 않고 종료하므로 로그를 확인해 재시작한다.
인증 실패 직후 반복 실행하지 않는다. `--interval-seconds`는 60초 이상이다.

## 저장·소비 계약

- `001_rest_snapshot.sql`은 별도 checksum·migration lock으로 관리한다.
- `market_rest_quotes`: dataset/symbol별 최신 조회 결과. 응답 원문과 조회 시각을 보존한다.
  원문 현재가의 `stck_shrn_iscd`가 요청한 종목과 일치해야 저장한다.
- `market_rest_bars`: dataset/symbol/UTC minute별 제공자 OHLCV. 정수 원화 문자열,
  0 이상 거래량, OHLC 범위, 중복·미래 시각을 검증하고 한 번의 트랜잭션으로 저장한다.
- REST 봉을 개별 체결로 변환하거나 기존 `ingestion_ticks`·`processing_bars`·Redis 체결 캐시에 넣지 않는다.
  원문이 제공한 거래량 0인 봉은 유지하며, 누락된 봉은 생성하지 않는다.
- 현재가는 `source=kis-rest-price`, 정확한 체결 시각은 제공되지 않아 `eventTime=null`이다.
  `receivedAt`은 조회 완료 시각이며 체결 시각이 아니다. `chartAsOf`는 마지막 수신 분봉의 시작 시각이다.
- 분봉은 `source=kis-rest-minute`, `status=provisional`, `coverage=unknown`이다.
  `version`은 원문 해시에서 생성해 값 변경만 구분하며 크기로 수정 순서를 비교하지 않는다.
- 기본 조회는 KRX `J`, 한국 시간 현재 분과 `153000` 중 이른 시각, 과거 포함 `Y`, 최대 30개다.
  미래 시각을 요청하면 KIS가 현재 값으로 채울 수 있어 요청 시각을 제한한다. 당일 지원 API이며
  전체 거래일·이력·체결 공백 복원을 보장하지 않는다. 현재가는 시간외 거래를 반영할 수 있어
  정규장 분봉 마지막 종가와 일치하지 않을 수 있다.

Spring의 `MARKET_REST_FALLBACK_ENABLED=true`는 tick 현재가가 없는 종목,
또는 tick 봉이 전혀 없는 조회 범위에서만 REST 테이블을 조회한다. 지연된 tick도 자동 교체하지 않는다.
tick과 REST 봉을 합치거나 거래량을 이중 합산하지 않는다. Redis는 기존 tick 경로에서 사용한다.
REST 테이블은 Spring 시작 전에 이 Worker로 초기화해야 한다.

## 공식 근거와 검증

- [현재가 공식 예제](https://github.com/koreainvestment/open-trading-api/blob/main/examples_llm/domestic_stock/inquire_price/inquire_price.py)
- [당일 분봉 공식 예제](https://github.com/koreainvestment/open-trading-api/blob/main/examples_llm/domestic_stock/inquire_time_itemchartprice/inquire_time_itemchartprice.py)

2026-12-05 로컬 paper 환경에서 005930·000660 현재가 조회 및 각 30개 분봉의 MySQL 저장,
Spring 200 응답, Swagger Try it out, 모바일·데스크톱 종목 상세 표시를 확인했다.
이는 실제 KIS 조회 데이터이며 replay가 아니다. 실제 장중 WebSocket 체결 수신 검증은 별도다.
