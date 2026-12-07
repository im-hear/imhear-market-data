# MySQL Workbench에서 로컬 원천 데이터 확인

Workbench는 DB에 접속하는 프로그램이다. Docker의 MySQL 서버를 먼저 실행한다.

```bash
cd /Users/jjuyaa/Projects/ImHear/DATA
docker compose -f compose.pipeline.yaml up -d
```

## 연결 생성

Workbench 홈의 MySQL Connections 옆 + 버튼을 누른다.

| 항목 | 로컬 compose 기준 값 |
| --- | --- |
| Connection Name | ImHear Local |
| Connection Method | Standard (TCP/IP) |
| Hostname | 127.0.0.1 |
| Port | 13306 |
| Username | market_data |
| Password | 로컬 .env의 MYSQL_PASSWORD 값 |
| Default Schema | market_data |

Test Connection으로 확인한 뒤 저장하고 연결을 더블클릭한다.
Mac에서 접속하는 포트는 13306이다. 컨테이너 내부 포트 3306과 구분한다.
비밀번호는 KIS App Secret이나 Mac 로그인 비밀번호가 아니다.

## 조회

SQL 탭에 아래를 붙여 넣고 실행할 문장을 선택한 뒤 번개 버튼을 누른다.

```sql
USE market_data;
SHOW TABLES;

-- 합성 검증과 실제 수신 데이터를 먼저 구분
SELECT dataset, COUNT(*) AS row_count
FROM ingestion_ticks
GROUP BY dataset;

-- 실제 모의 환경 수신: 없으면 아직 수신·저장한 체결이 없는 것
SELECT symbol, event_time, received_at, price, volume, cumulative_volume
FROM ingestion_ticks
WHERE dataset = 'live-paper'
ORDER BY stored_at DESC
LIMIT 20;

-- 로컬 검증 데이터: 실제 KIS 체결이 아님
SELECT dataset, symbol, event_time, price, volume
FROM ingestion_ticks
WHERE dataset LIKE 'replay-%'
ORDER BY stored_at DESC
LIMIT 20;
```

`event_time`과 `received_at`은 UTC 값이다. 한국 시간으로 확인하려면:

```sql
SELECT symbol, DATE_ADD(event_time, INTERVAL 9 HOUR) AS event_time_kst, price, volume
FROM ingestion_ticks
WHERE dataset = 'live-paper'
ORDER BY stored_at DESC
LIMIT 20;
```

REST 일봉은 별도 `market_rest_daily_bars` 테이블에 저장한다. [일봉 저장·조회](daily-storage.md)를 참고한다.
SCHEMAS 목록이 비어 있으면 새로고침하고 market_data → Tables → ingestion_ticks를 확인한다.
기존 실험의 다른 테이블이 있어도 #18의 원천 테이블은 ingestion_ticks이다.

공식 연결 항목 설명: https://dev.mysql.com/doc/workbench/en/wb-mysql-connections-methods-standard.html

## 키움 REST 조회 결과 확인 (#30)

Workbench는 저장 결과를 확인하는 도구다. 키움 요청은 DATA 터미널의 Worker가 실행한다.
먼저 `.env`에 MARKET_PROVIDER=kiwoom 및 키움 모의 키·허용 IP를 준비한 뒤 실행한다.

```bash
uv run python -m imhear_market_data.rest_snapshot --env-file .env --symbols 005930 --once
```

성공 출력의 source는 kiwoom-rest-price다. 아래 SQL은 **실제 모의 API 조회 후에만** 결과가 나온다.
통합 테스트 합성 데이터는 별도 replay namespace이며 여기 표시되지 않는다.

```sql
SELECT dataset, symbol,
       JSON_UNQUOTE(JSON_EXTRACT(payload, '$.source')) AS source,
       JSON_UNQUOTE(JSON_EXTRACT(payload, '$.price')) AS price,
       JSON_UNQUOTE(JSON_EXTRACT(payload, '$.receivedAt')) AS received_at
FROM market_rest_quotes
WHERE dataset = 'live-kiwoom-paper';

SELECT symbol, minute AS minute_utc,
       JSON_UNQUOTE(JSON_EXTRACT(payload, '$.open')) AS open_price,
       JSON_UNQUOTE(JSON_EXTRACT(payload, '$.high')) AS high_price,
       JSON_UNQUOTE(JSON_EXTRACT(payload, '$.low')) AS low_price,
       JSON_UNQUOTE(JSON_EXTRACT(payload, '$.close')) AS close_price,
       JSON_EXTRACT(payload, '$.volume') AS volume
FROM market_rest_bars
WHERE dataset = 'live-kiwoom-paper'
ORDER BY minute DESC LIMIT 20;
```

일봉은 `market-data daily --store`로 JSON과 DB에 저장한다. 기존 파일은 `daily-import --input`으로 적재한다.
Postman은 키움 외부 API를 직접 점검할 때 사용할 수 있지만, DATA 파이프라인 검증에는
위 CLI를 사용한다. 현재 DATA FastAPI에는 현재가·분봉 조회 HTTP endpoint가 없다.
PR 캡처는 테스트 통과 출력과 위 표를 권장하며 .env·토큰·인증 헤더는 포함하지 않는다.
