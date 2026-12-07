# 일봉 저장

기간별 차트·거래량 조회를 위해 일봉을 지금부터 DB에 누적한다. JSON은 원문 검증·재처리용이며,
서비스 조회는 정규화한 DB 테이블을 사용하도록 BE에서 후속 연결한다.
이 테이블은 DATA 소유이며 전체 프로젝트 ERD 구축을 대신하지 않는다.

## 실행

DATA 폴더에서 실행한다. 기존 Docker MySQL을 사용한다.

```sh
# 신규 API 조회: 원문 파일과 DB 모두 저장. output은 매번 새 경로로 지정.
uv run market-data --env-file .env daily --symbol 005930 \
  --start 2026-12-01 --end 2026-12-07 \
  --output /tmp/kiwoom-daily-new.json --store

# 이미 조회한 파일: API 키·토큰 호출 없이 DB에 적재
uv run market-data --env-file .env daily-import --input /tmp/kiwoom-daily-check.json
```

`--store`를 생략하면 기존처럼 JSON만 생성한다. DB 저장 실패 시 원문 파일은 남으므로
`daily-import`로 재시도한다. inserted/updated/unchanged/stale 건수를 출력한다.
최초 적재 때 테이블을 자동 생성한다. 이미 적용된 001 SQL은 변경하지 않는다.

## 저장 계약

- 테이블: `market_rest_daily_bars`. 키: dataset + symbol + business_date + adjusted.
- 현재는 키움 KRX 6자리 종목·비수정주가(adjusted=0)만 지원한다. 수정주가 입력은 거부한다.
  NXT/SOR·수정주가를 지원할 때 거래소·기준일 계약부터 확장해야 한다.
- 거래일은 원천 `dt`를 DATE로, 수집 시각은 UTC DATETIME(6)으로 보존한다.
- OHLC는 부호를 제거한 원화 정수 DECIMAL(12,0), 거래량은 주 단위 BIGINT다.
  원래 가격 부호와 거래대금 등 응답 필드는 `raw_payload`에 그대로 남긴다.
- 같은 시각·같은 원문은 중복 처리, 같은 시각·다른 원문은 오류로 전체 배치를 취소한다.
  더 최신 수집 결과는 갱신하며 과거 파일로 최신 결과를 덮지 않는다.
- 일봉은 체결·분봉·최신가·알림 테이블을 갱신하지 않는다. 빈 거래일을 만들지 않는다.
- status는 provisional이다. 거래소 세션/종가 확정 정책이 정해지기 전 확정봉으로 표시하지 않는다.
- 한 요청은 최대 90일 차이의 날짜 범위다. 장기 백필은 구간을 나누어 실행한다.

## Workbench 조회

```sql
SELECT dataset, symbol, business_date, open_price, high_price, low_price,
       close_price, volume, adjusted, status, fetched_at, source
FROM market_rest_daily_bars
WHERE dataset = 'live-kiwoom-paper' AND symbol = '005930' AND adjusted = 0
ORDER BY business_date DESC;
```

## 추후 작업

처음에는 필요한 과거 구간을 백필하고, 운영 시 거래일 종료 후 공급자 일봉이 준비됐을 때
당일 및 최근 구간을 다시 조회하는 배치를 연결한다. 정확한 실행 시각·재시도·정정 재조회 범위·
수정주가 정책·보관 기간은 별도 운영 계약으로 정한다. 이번에는 스케줄러를 추가하지 않는다.
BE 기간 조회 API·FE 차트·AGENT 도구 연결은 각 저장소의 후속 작업이다.
