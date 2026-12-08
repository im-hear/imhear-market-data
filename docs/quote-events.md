# 종목 상세용 실시간 현재가 이벤트 (#33)

키움의 **시장 체결 시세**로 종목 상세의 현재가·기준 시각을 갱신하기 위한 DATA → BE 계약이다.
여기서 체결은 시장에서 발생한 거래를 뜻한다. 사용자 주문 접수·매수/매도 체결·계좌 처리는 포함하지 않는다.
BE SSE와 FE 연결은 후속 작업이며, 이 변경만으로 화면이 실시간 갱신되지는 않는다.

## 흐름과 갱신 시점

```text
키움 WebSocket 0B → 수집기 → ticks.v1
  → 가공 Consumer: MySQL 최신가·분봉·Outbox 커밋 → Redis 갱신 → 입력 offset 확정
  → 별도 Outbox Worker: derived.v1 발행 → Kafka ack → sent_at 커밋
  → BE 소비·SSE → FE 종목 상세 (후속)
```

- Redis는 주기 배치가 아니라 입력 체결을 처리할 때 갱신한다.
- `quote.updated`는 키움 최신가의 정렬 키가 전진할 때 기록한다. 최초 체결도 포함한다.
- 같은 가격의 새 체결도 시각·순서가 바뀌므로 발행한다. 가격 변화음 발생 여부는 FE가 판단한다.
- 중복은 재생성하지 않고, 늦은 체결은 과거 분봉만 수정하며 최신가 이벤트는 만들지 않는다.
- 기존 KIS 데이터셋, REST 스냅샷, 일봉 저장에는 이 이벤트를 추가하지 않는다.
- Outbox는 대기 이벤트가 있으면 연속 발행하며, 비어 있을 때만 250ms 대기한다.
  이는 지연 보장이 아니다. Kafka backlog·DB·네트워크 지연을 별도로 관측해야 한다.

## 토픽과 메시지

| 항목 | 계약 |
| --- | --- |
| 토픽 | `imhear.{dataset}.derived.v1` |
| 키움 모의 토픽 | `imhear.live-kiwoom-paper.derived.v1` |
| 키움 실전 토픽 | `imhear.live-kiwoom-real.derived.v1` |
| Kafka key | 6자리 종목코드 문자열, 예: `005930` |
| 이벤트 type / schemaVersion | `quote.updated` / `1` |
| 기존 타입 | 같은 토픽의 `bar.updated`, `price.alert` 유지 |
| replay | `replay-kiwoom-*` namespace, `data.sample=true` |

완전한 합성 예시는 [quote-updated.json](examples/quote-updated.json)에 있다.
`tests/test_quote_events.py`가 실제 MySQL Outbox 출력과 이 예시의 계약을 비교한다.
BE도 이 예시를 소비 계약 테스트에 사용한다. 이슈 #33의 BE 연결 PR은 아직 없다.

기존 envelope의 `eventId`, `dataset`, `symbol`, `type`, `schemaVersion`, `data`를 유지한다.
다음은 `data`의 필드다. 모두 필수이며 null은 허용하지 않는다.

| 필드 | 의미·형식 |
| --- | --- |
| sourceEventId | 원천 Tick의 64자리 소문자 SHA-256 ID |
| market / currency | `KRX` / `KRW` |
| price | 1~999999999999 범위의 원화 정수 문자열 |
| asOf | 원천 체결 시각. UTC ISO 8601, 캐시 저장·발행 시각으로 바꾸지 않음 |
| receivedAt | 수집기의 수신 시각. 재발행 때 현재 시각으로 바꾸지 않음 |
| source | `kiwoom-ticks` |
| orderKey | UTC `yyyyMMddHHmmssffffff` 20자리 + 누적 거래량 16자리, 총 36자리 숫자 문자열 |
| sample | replay면 true, live면 false |
| coverage | `unknown`. 수집 구간의 완전성을 보장하지 않음 |

`orderKey`는 같은 dataset·symbol 안에서 **문자열 사전순**으로 비교한다.
JavaScript number 등 숫자형으로 변환하지 않는다. 수신 시각이나 envelope ID로 정렬하지 않는다.
키움의 날짜 없는 체결 시각에 붙인 영업일은 기존 수집기에서 실행자가 확인한 날짜다.
거래소 고유 ID가 없으므로 원천 ID는 dataset·시장·종목·체결 시각·누적량을 해시한 값이다.
같은 ID·다른 원문은 기존 저장 경로에서 충돌로 중단한다. 공급자 정정·누적량 리셋을 완전히 판별하지는 못한다.

envelope `eventId`는 UTF-8 문자열
`{dataset}:{symbol}:quote.updated:{sourceEventId}`의 SHA-256이다.
원천 ID와 파생 이벤트 ID는 다르며, 같은 Outbox 행의 재발행은 ID와 payload 전체를 유지한다.
원천 rawFields·키·토큰·계좌 정보·거래 허용 플래그는 전달하지 않는다.

## BE 소비·복구 기준

1. 설정한 live dataset과 토픽만 구독한다. Kafka key와 symbol, schemaVersion, source,
   가격·시각·orderKey·sample을 검증한다. 알려진 타입은 각 처리기로 분기하고,
   알 수 없는 타입·버전은 성공 처리하지 말고 별도 격리/관측한다. 부가 필드는 무시할 수 있다.
2. eventId로 중복을 억제한다. 같은 ID·다른 payload는 충돌로 처리한다.
   수신 시각만 달라진 원천 재전송은 DATA에서 먼저 중복 제거되므로 같은 Outbox 이벤트를 바꾸지 않는다.
3. 종목별 마지막 orderKey보다 작은 이벤트는 화면에 적용하지 않는다.
   같은 orderKey·같은 sourceEventId는 중복, 같은 orderKey·다른 sourceEventId는 충돌이다.
   여러 Outbox Worker나 재발행 때문에 Kafka 도착 순서가 원천 순서와 같다고 가정하지 않는다.
4. 처리 상태·중복 억제에 필요한 영구 상태를 커밋한 뒤 consumer offset을 확정한다.
   BE 재시작 후에도 최신 순서가 후퇴하지 않게 한다. SSE 전송 자체의 exactly-once는 보장하지 않는다.
5. 최초 접속·재연결은 구독이 준비됐음을 확인하고 이벤트를 잠시 버퍼링한 다음,
   **MySQL processing_latest 또는 동등한 내구성 최신 상태**에서 스냅샷을 읽는다.
   Redis는 지연될 수 있으므로 이 동기화 스냅샷의 근거로 단독 사용하지 않는다.
   구독 전 이미 발행된 이벤트는 버퍼에 없으므로 Redis가 오래된 경우 놓칠 수 있다.
   스냅샷과 유지 중인 클라이언트 상태 중 큰 orderKey를 기준으로 더 새로운 이벤트만 적용한다.
   버퍼는 상한을 두고 넘치면 다시 동기화한다. BE에 DB 기준 스냅샷 조회와
   같은 기준의 orderKey/sourceEventId를 제공하는 작업이 필요하다.
6. `asOf`와 `receivedAt`으로 지연을 판단한다. 이벤트 도착·Redis 값 존재만으로 fresh라고 표시하지 않는다.
   장외·휴장·연결 단절·장중 무거래는 별도 상태 근거가 필요하다.

최신가·분봉·Outbox는 같은 MySQL 트랜잭션이다. 원천 저장은 앞선 별도 트랜잭션이며,
가공 실패 시 원천은 남아 재처리할 수 있다. Redis 실패 시 입력 offset을 확정하지 않고 재처리로 복구한다.
**Outbox 발행은 Redis 복구 완료를 기다리지 않는다.** 이벤트는 커밋된 DB 스냅샷이지만
그 순간 Redis에는 이전 값이 있을 수 있다. BE는 오래된 REST 응답으로 새 이벤트를 덮지 않아야 한다.
Kafka ack 후 sent_at 커밋 전에 죽으면 같은 이벤트가 다시 발행된다(at-least-once).

## 실행·전환

기존 [키움 실행 설정](kiwoom-migration.md)을 사용한다. 별도 테이블·마이그레이션·플래그는 없다.
아래 가공 Consumer와 Outbox Worker는 각각 별도 터미널에서 실행한다.
키움 collect도 별도로 실행 중이어야 하며, 동일 dataset 가공 그룹을 불필요하게 새로 만들지 않는다.

```sh
uv run market-process --env-file .env --dataset live-kiwoom-paper init
uv run market-process --env-file .env --dataset live-kiwoom-paper consume --group processing-kiwoom-paper
uv run market-process --env-file .env --dataset live-kiwoom-paper outbox
```

배포 순서: BE의 새 타입 지원/기존 타입 분기 → DATA 가공 Consumer 교체 → BE SSE·FE 연결 검증.
구버전·신버전 가공 Worker를 같은 dataset에 오래 혼용하지 않는다. 구버전이 처리한 체결에는
quote.updated가 없으며, 이미 processing_seen에 기록된 과거 체결의 이벤트를 소급 생성하지 않는다.
현재 스냅샷은 REST로 읽고 새 체결부터 이벤트를 받는다. 수집기 변경이나 Kafka 이력 재생은 필요하지 않다.
롤백하면 새 quote.updated 생성만 멈춘다. 이미 커밋된 Outbox·Kafka 메시지는 남으므로
소비자 호환성을 먼저 제거하거나 live 데이터를 삭제하지 않는다.

## 검증

```sh
# 로컬 Compose 전용 테스트 암호이며 실제 키움 API를 호출하지 않는다.
PIPELINE_INTEGRATION=1 MYSQL_PASSWORD=local-development-only uv run pytest
```

- 원천 형식의 합성 WebSocket 수신 → 실제 Kafka → MySQL/Redis → Outbox → 실제 Kafka 소비 검증.
- 중복·역순·동일 초 누적량·동일 가격 새 체결·동시 처리·ID 충돌·DB rollback 검증.
- Redis 실패 후 재처리, Kafka ack 후 재발행 시 동일 ID/payload 유지 검증.
- 실제 키움 정규장 연속 수신, 운영 지연·처리량, BE·FE 연결 검증은 별도로 남아 있다.

2026-12-08 로컬 검증: 전체 102개 통과(skip 없음), Ruff check/format·패키지·Docker 빌드 통과.
기존 FastAPI/Starlette의 httpx 사용 deprecation warning 1건은 남아 있다.

### 실제 키움 모의 서버 수신 확인 (2026-12-08)

- 16:19:45 KST에 실제 `0B` 응답을 수신했으나, 기존 파서가 거래소 필드 `9081`을
  `"1"`로 가정해 중단했다. [공식 명세](https://openapi.kiwoom.com/guide/apiGuideContents/14/0B)와
  실수신 값은 `"KRX"`다. 파서와 합성 픽스처를 수정하고 NXT·숫자 코드·누락 값 거부를 검증했다.
- 수정 후 16:21:48 KST에 실제 모의 서버에서 삼성전자 시세 1건을 새로 수신했다.
  원천 시각 `2026-12-08T07:21:48+00:00`, 수신 시각 `2026-12-08T07:21:48.055133+00:00`.
- `live-kiwoom-paper`의 MySQL 최신가·Redis payload·quote.updated의 원천 ID 일치를 확인했다.
  Outbox sent_at은 `2026-12-08 07:21:48.163413` UTC이며, 별도 Kafka 소비로
  이벤트 ID·payload·종목 key 일치를 확인했다. 사용자 주문은 호출하지 않았다.
- 단건 전 구간 검증이며 정규장 연속 수신·무결측·운영 성능 보장은 아니다.
  회귀 검증은 전체 108개 통과(skip 없음), Ruff check/format 통과.
