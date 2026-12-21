# 시장 데이터 가공 실행·소비 계약 (#19)

## 역할과 흐름

#18은 KIS → Kafka → 원천 저장을 담당한다. #19는 별도 Consumer group으로 같은 체결을 읽어
최신가·분봉·급등락 이벤트를 만든다. DATA Python이 감지·발행하고 BE Java가 조회 API,
모의체결 판단, 수신자 선택·사용자 알림을 담당한다. BE 코드는 이번 변경에 포함하지 않는다.

원천 저장 → 종목 잠금 → 중복 기록·최신가·분봉·Outbox 한 DB 트랜잭션 →
DB 최신가로 Redis 복구 → Kafka offset 확정 순서다. 원천 저장이 이미 있어도 파생 처리를 수행한다.
Redis 실패 시 프로세스를 재시작하면 미확정 메시지를 다시 읽고 집계 중복 없이 캐시를 복구한다.
잘못된 메시지는 건너뛰지 않고 Worker를 실패시킨다. 운영 격리·경보는 후속 작업이다.

## 실행

프로젝트 루트에서 `uv sync --frozen` 후 기존 Kafka·MySQL과 Redis를 실행한다.
Compose의 로컬 호스트 포트는 Kafka 19092, MySQL 13306, Redis 16379이며 컨테이너 내부 포트와 다르다.
기존 .env의 MySQL 접속 설정을 사용하고 `REDIS_URL=redis://127.0.0.1:16379/0`을 추가한다.
비밀번호 변경은 DB 기존 볼륨의 사용자 비밀번호를 자동 변경하지 않는다.

```sh
uv run market-process --env-file .env --dataset live-paper init
# 터미널 1: #18 raw consumer와 다른 group을 반드시 사용한다.
uv run market-process --env-file .env --dataset live-paper consume --group imhear-processing-paper-v1
# 터미널 2: 파생 이벤트 발행
uv run market-process --env-file .env --dataset live-paper outbox
# 조회
uv run market-process --env-file .env --dataset live-paper quote --symbol 005930
uv run market-process --env-file .env --dataset live-paper bars --symbol 005930 \
  --start 2026-12-03T09:00:00+09:00 --end 2026-12-03T10:00:00+09:00 --interval-minutes 5
```

실제 수신은 #18 collect를 별도 실행해야 한다. 이 명령들만 실행해도 체결이 생기는 것은 아니다.
최초 소비는 Kafka에 남은 메시지부터 시작한다. 이미 retention으로 삭제된 과거 데이터 전체의
자동 DB 재집계는 지원하지 않는다. 재시작에는 동일 group을 사용한다.

급등락은 기본 비활성이다. 팀 검토 전 임시 정책 시험 시 consume에
`--enable-provisional-alerts`를 명시한다. 일간 기준가는 명시적으로 등록한다.

```sh
uv run market-process --env-file .env --dataset live-paper reference \
  --symbol 005930 --business-date 2026-12-03 --reference-date 2026-12-02 --price 70000
```

위 가격은 **명령 형식 예시**다. 실제 확인한 이전 거래일 종가로 교체해야 한다.
기준가 미등록 시 일간 감지는 생략한다. 동일 날짜의 다른 기준가로 덮어쓰기는 거부한다.
정책 활성화 이전에 처리된 체결에서 과거 알림을 소급 생성하지 않는다.

### 직전 거래일 검증 (#45)

`reference`는 한국 날짜 기준으로 시세일이 KRX 거래일이고 기준일이 그 직전 거래일일 때만
등록한다. 주말과 [XKRX 휴장일](news-polling-policy.md)을 건너뛴다. 예를 들어 2026-12-21에는
2026-12-18만 허용하며 2026-01-02에는 연말 휴장과 신정을 건너뛰어 2025-12-30을 허용한다.
종목별 거래 중단이나 종가 누락 시 더 오래된 가격으로 대체하지 않는다. 확인한 종가가 없으면
등록을 생략한다. 해당 키가 없으면 BE는 현재가를 유지하고 종가 상태를 `MISSING`으로 반환한다.

- 로컬 `holidays`의 XKRX 달력(2000~2099년)을 사용한다. 필요한 연도가 범위 밖이거나
  달력이 비어 있거나 로딩에 실패하면 쓰기 전에 중단한다. 가격 자체의 출처는 등록자가 확인한다.
- 달력 배포 이후 발표된 임시 휴장은 자동 수신하지 않는다. 거래소 공지로 확인한 날짜에 한해
  `--extra-closed-date YYYY-MM-DD`를 날짜별로 반복 지정한다. 이 옵션은 해당 명령에만 적용하며
  뉴스 수집 설정의 예외 날짜는 자동 적용하지 않는다. 휴장 여부가 불확실하면 등록을 보류한다.
- 기존 MySQL 제약은 날짜 선후 관계만 검사한다. 직접 INSERT는 검증을 우회하므로 등록 명령을 사용한다.
  이미 등록한 값은 자동 수정하지 않는다. 아래 조회로 대상 데이터셋의 날짜 쌍을 확인하고
  `core.krx.previous_trading_day(business_date)` 및 당시 거래소 공지와 대조한다.
  오류가 있으면 해당 종목과 원천 종가를 확인한 뒤 별도 정정 마이그레이션으로 처리한다.

```sql
SELECT business_date, reference_date, COUNT(*) AS row_count
FROM processing_reference
WHERE dataset = 'live-paper'
GROUP BY business_date, reference_date
ORDER BY business_date, reference_date;
```

검증은 등록 시에만 실행한다. 실시간 체결 처리와 BE 조회에 달력 호출을 추가하지 않는다.
로컬 Python 3.13.18에서 DB 동작을 비운 단일 스레드로 위 월요일 사례를 1회 예열 후
`timeit.repeat(number=10000, repeat=5)`로 측정했다. 등록 1건당 평균은 4612189에서
1.24~1.33µs, 변경 후 2.64~3.01µs였다. 최초 연도별 달력 생성과 실제 DB 지연은 제외했다.

## 계약

- 가격: 원화 소수 문자열. 거래량: 개별 체결 수량의 정수 합. 시각: UTC 오프셋 포함.
- 최신가: `asOf`는 원천 체결 시각, `receivedAt`은 수신 시각. 캐시 키는
  `imhear:quote:v1:{dataset}:{symbol}`, hash의 payload는 원천 Tick JSON이다.
  Redis 값에 freshness 결과를 영구 저장하지 않는다. 읽는 시점에 계산해야 한다.
- `quote` 명령은 MySQL 최신가를 조회하고 Redis도 복구하는 진단 경로다.
  상태는 unavailable/sample/future/stale/fresh. `eligibleForSimulation`은 임시 freshness 참고값이며
  주문 승인·장 운영·계좌/잔고 검증을 대신하지 않는다. BE는 같은 임시값을 무조건 확정 정책으로 쓰면 안 된다.
- 정렬: 체결 시각 + 누적 거래량. 원천 ID 충돌은 #18 기준으로 오류 처리한다.
- 분봉: 체결 시각 기준 [분 시작, 다음 분 시작). 지연 체결로 과거 봉을 수정하고 version을 올린다.
  시가·종가는 정렬 키의 처음/마지막, 고저는 유효 가격의 최댓값/최솟값이다.
- 조회: 최대 7일, [start,end), 시간 오름차순. 시작·끝은 선택한 간격의 UTC 경계에 맞춰야 한다. 1/5/15/30/60분 지원.
  추가 간격 봉의 revision은 구성 분봉 버전들의 해시이며 숫자 크기 비교용이 아니다.
  모든 봉은 provisional/coverage=unknown이다. 빈 봉을 만들거나 무결측을 주장하지 않는다.
- 과거 일봉은 #18 daily의 `kis-rest-daily` JSON을 별도 사용한다. 실시간 분봉은 `kis-ticks`이며
  분봉과 일봉을 같은 간격처럼 연결하지 않는다. 과거 분봉 REST의 실전 계정 검증·자동 병합은 미완료다.
- 출력 topic: `imhear.{dataset}.derived.v1`, key=종목 코드. `bar.updated`, `price.alert` 공통 envelope는
  schemaVersion/eventId/dataset/symbol/type/data. schemaVersion=1 이외는 소비자가 거부·격리한다.
- 키움 데이터셋은 최신 체결이 전진할 때 `quote.updated`도 같은 Outbox/토픽에 기록한다.
  기존 KIS 출력은 유지한다. [최신가 이벤트 계약](quote-events.md)의 중복·역순 처리와 배포 순서를 따른다.
- Outbox는 Kafka ack 이후 sent_at을 기록한다. 그 사이 장애는 같은 eventId 재발행을 일으킨다.
  BE는 eventId 중복 억제와 실제 처리 변경을 같은 영구 트랜잭션으로 묶어야 한다.
  여러 Outbox Worker는 순서를 바꿀 수 있다. 봉은 (dataset,symbol,start)별 가장 큰 version만 반영하고,
  알림은 수신 순서로 원천 발생 순서를 추측하지 않는다.
- replay 데이터는 별도 dataset/topic/cache로 격리되고 알림에도 sample=true가 들어간다.
  서비스 소비자는 live 환경의 허용 목록만 구독해야 한다.

## MySQL 확인

```sql
SELECT dataset, symbol, JSON_UNQUOTE(JSON_EXTRACT(payload, '$.price')) AS price
FROM processing_latest;
SELECT dataset, symbol, minute,
       JSON_EXTRACT(payload, '$.volume') AS volume,
       JSON_EXTRACT(payload, '$.version') AS version
FROM processing_bars ORDER BY minute DESC LIMIT 20;
SELECT dataset, COUNT(*) AS total,
       SUM(sent_at IS NULL) AS pending
FROM processing_outbox GROUP BY dataset;
```

테스트는 고유 replay dataset만 추가한다. 기존 live 저장 내용과 혼동하지 않는다.
임시 정책과 미검증 범위는 [PR 전달 사항](issue-19-pr-notes.md)에 정리한다.
