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

REST 일봉 조회는 현재 JSON 파일에 보관하므로 이 테이블에 표시되지 않는다.
SCHEMAS 목록이 비어 있으면 새로고침하고 market_data → Tables → ingestion_ticks를 확인한다.
기존 실험의 다른 테이블이 있어도 #18의 원천 테이블은 ingestion_ticks이다.

공식 연결 항목 설명: https://dev.mysql.com/doc/workbench/en/wb-mysql-connections-methods-standard.html
