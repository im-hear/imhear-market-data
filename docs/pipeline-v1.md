# KIS 파이프라인 버전 1 구현 계획과 계약

작업은 [#14](https://github.com/im-hear/imhear-market-data/issues/14)에서 관리한다.
사용자는 2026-12-03 과거 분봉 수정을 승인했다.

## 목표와 순서

- [x] 체결 모델·KRX 프레임 파서와 원천 검증
- [x] Kafka·MySQL 실행 환경과 버전 있는 스키마
- [x] 원천·분봉·Outbox의 원자적 저장과 중복/충돌 검증
- [x] 수집·재생·Consumer·Outbox CLI
- [x] 같은 입력의 건별/배치 성능 비교와 장애 재시작 검증
- [x] 실행 문서와 실제 검증 결과

Python 3.13과 기존 FastAPI 시작점을 유지한다. Worker는 별도 CLI로 실행한다.
Redis·급등락·BE 통합은 후속 범위다.
MCP는 개발 중 API 검색에 사용하며 런타임은 KIS에 직접 연결한다.

## 계약

JSON 필드는 camelCase, 원화 가격은 소수 문자열, 수량은 양의 정수다.
시각은 timezone이 있는 ISO 8601이며 DB는 UTC로 저장한다.
KRX H0STCNT0의 46필드 구형과 MARKET_CLS_CODE가 추가된 47필드 형식을 명시적으로 지원한다.
프레임 건수와 필드 수가 다르면 실패한다. API 원문은 체결 프레임만 캡처하고 인증 응답은 기록하지 않는다.

원천에 독립된 체결 ID가 없어 환경·종목·영업일·체결 시각·누적 거래량의 SHA-256을 사용한다.
이 키는 누적량의 유일성과 제공자 정정 방식에 의존한다. 동일 키·다른 체결 내용은 충돌로 중단한다.
수신 시각은 내용 비교에서 제외한다. KIS 재접속 중 완전 복구나 무손실을 보장하지 않는다.
거래소 내부 동일 초 순서는 누적 거래량으로 정한다. 누적량 역행/정정은 조사 대상이다.

dataset은 live-paper/live-real 또는 replay-로 시작하는 실험 ID다.
실험 ID는 소문자·숫자·하이픈·밑줄로 제한해 MySQL collation과 Kafka 이름의 차이를 방지한다.
재생은 별도 Kafka 토픽과 DB dataset을 사용해 실시간 데이터와 섞이지 않게 한다.
Kafka 키는 종목코드이며 파티션 수 변경은 동시 진행하지 않는다.

분봉은 UTC 분 시작 이상·다음 분 시작 미만이다. KIS 체결 시각에서 변환한다.
시가/종가는 (체결 시각, 누적량) 순서다. 무거래 분을 생성하지 않는다.
모든 분봉은 수정 가능한 잠정 집계이며 확정/장 마감 상태를 추측하지 않는다.
늦은 체결도 해당 분봉을 수정한다. 새 체결이 반영된 트랜잭션마다 분봉 버전을 올린다.
Outbox는 전체 분봉 스냅샷과 버전을 보낸다. 소비자는 dataset·종목·분별로 높은 버전만 적용한다.

## 저장과 실패

분봉 행을 정렬된 순서로 잠근 뒤 원천 ID를 검사한다. 신규 원천·분봉·Outbox를 한 번에 커밋한다.
그 뒤에만 Kafka offset을 확정한다. 불량 메시지는 offset을 넘기지 않고 Worker를 실패시킨다.
원본은 Kafka에 남으며 원인 수정 후 같은 그룹으로 재실행한다. 격리·스킵은 별도 운영 결정이다.
Outbox는 Kafka 발행 확인 뒤 완료 처리한다. 발행 후 종료 시 같은 ID가 재발행될 수 있다.
Kafka 보존 기간을 넘은 장애와 수집 전 네트워크 공백은 이 범위의 보장 밖이다.

## 비교 실험

batch-size=1과 더 큰 batch-size를 동일 데이터·장비·입력 속도로 비교한다.
최대 대기 시간과 배치 상한을 둔다. 오류/중복 방지 로직은 모든 설정에서 동일하다.
입력 수, 신규/중복 수, 처리량, 저장 p95, Kafka 입력→DB 반영 지연, 커밋 횟수를 기록한다.
메모리와 CPU, Kafka lag는 실행 환경에서 별도 관측한다.
장애 지점은 before-db-commit, after-db-commit, after-offset-commit,
after-outbox-send로 두며 테스트 실행에서만 명시적으로 활성화한다.

## 조사 근거

2026-12-03 설치된 KIS Code Assistant MCP에서 ccnl_krx와 auth_ws_token을 검색했다.

- [체결 필드](https://github.com/koreainvestment/open-trading-api/blob/main/examples_llm/domestic_stock/ccnl_krx/ccnl_krx.py)
- [인증·heartbeat 예제](https://github.com/koreainvestment/open-trading-api/blob/main/examples_user/kis_auth.py)
- [환경별 주소](https://github.com/koreainvestment/open-trading-api/blob/main/kis_devlp.yaml)

## 검증 기록

최종 로컬 검증은 `PIPELINE_INTEGRATION=1 uv run pytest` 20개 통과,
Ruff 정적·서식 검사, wheel/sdist 패키징, Docker 이미지 빌드 통과다.
기존 FastAPI TestClient의 httpx 사용 관련 폐기 예정 경고 1개가 남아 있다.

2026-12-03 macOS ARM64, Python 3.13.18, Docker Desktop, MySQL 8.4,
Kafka 3.9.1의 로컬 단일 브로커에서 합성 체결 1,000건을 각 설정별 3회 처리했다.
토픽은 3파티션이며 테스트 입력은 한 종목·두 분봉이다.
DB/Outbox 처리와 offset 확정이 모두 포함되며 다른 실험과 dataset을 분리했다.

| 배치 크기 | 처리량 3회 (건/초) | 처리량 중앙값 | DB 커밋 | DB 배치 p95 중앙값 |
| --- | --- | --- | --- | --- |
| 1 | 130.69 / 125.92 / 133.96 | 130.69 | 1,000 | 8.39ms |
| 50 | 2827.54 / 2670.74 / 2969.91 | 2827.54 | 20 | 14.32ms |
| 100 | 3882.15 / 3471.51 / 3976.10 | 3882.15 | 10 | 18.20ms |

모든 실행에서 최종 거래량 1,000을 확인했다. 이 조건의 처리량 중앙값은
100건 배치가 건별 처리 대비 약 29.7배다. 배치당 DB 지연은 증가했다.
작은 단일 종목 backlog 실험이므로 운영 장중 지연·다종목 성능·최적 배치 크기를 확정하지 않는다.
Kafka→DB p95 중앙값은 10,913ms / 3,957ms / 3,883ms이며 초기 적체와 그룹 배정 시간을 포함한다.
원본 측정은 로컬 `var/benchmark-results.jsonl`에 있다.

장애 테스트는 실제 자식 프로세스를 종료 코드 86으로 끝내고 같은 Consumer Group으로 재시작했다.
DB 커밋 전 rollback, 커밋 후 중복 제거, offset 후 재전달 없음,
Outbox 발행 후 재발행과 버전 기반 소비를 확인했다.
추가 회귀 검증은 다중 분봉 동시 트랜잭션의 current read, dataset 대소문자,
heartbeat가 지속되는 부분 구독 승인 누락을 포함한다.

실제 KIS 키가 로컬에 준비되지 않아 장중 실수신은 미검증이다.
collector는 테스트 WebSocket으로 인증 주입·제어 메시지·체결 전달·승인 timeout을 검증했다.
Kafka partition rebalance 도중 DB 장기 지연, 실제 KIS 재접속과 원천 ID 유일성은 추가 검증이 필요하다.
현재 기본 batch-size는 기준 실험용 1이다. 운영 기본값은 입력 특성과 지연 요구사항을 측정한 뒤 정한다.
