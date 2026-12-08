# 공시 개발 지침 적용과 검증 (#35)

## 적용 범위

develop `685f63b`의 구조·예외처리·성능 기준을 공시 실행 경로에 적용했다. 기존 `dart.client/worker/storage` 책임은 유지한다. 실제 뉴스와 공유하는 실행 상태·오류 분류·로그만 `core/document_worker.py`, HTTP 대기 지시 파싱만 `core/http_retry.py`에 둔다. 범용 수집기나 저장소 상속 구조는 추가하지 않았다.

| 기준 | 적용 내용 |
| --- | --- |
| 오류 분류 | DB 인증·권한·잘못된 DB 설정과 알 수 없는 RuntimeError는 재시도하지 않는다. 연결 단절·잠금 충돌·일시적인 Kafka 전달 오류만 재시도한다. Kafka 인증·토픽 권한 실패는 중단한다. |
| 유한 복구 | 연속 실패는 기본 3회 재시도 후 non-zero 종료한다. `--max-retries 0..10`으로 조절하며 `--once`는 재시도하지 않는다. 성공한 전체 수집/발행 주기에서 예산을 초기화한다. |
| 시간 경계 | 실패 첫 관측 이후 120초 범위에서 다음 재시도를 예약한다. 실행 중인 전체 수집을 120초에 강제 취소하는 제한은 아니다. 기존 요청 timeout·페이지 상한은 별도로 유지한다. |
| 제공자 호출 | 공시 한 페이지의 HTTP·점검 응답이 합쳐 최대 3회 요청하도록 중첩 재시도를 제거했다. 지수 대기+jitter를 사용하고 429는 중단한다. Retry-After가 30초 이내면 그 이상 대기하며, 더 길면 해당 프로세스의 자동 재시도를 중단한다. |
| 관측 | stdout/stderr JSON에 runId·worker·command·stage·attempt·elapsedMs·수량 또는 고정 오류 코드를 남긴다. 원문 예외·키 포함 URL·요청/응답 본문은 출력하지 않는다. |
| 원인 보존 | HTTP·파싱 예외를 내부 cause로 보존한다. 공개 로그에는 원문 traceback을 노출하지 않는다. |
| 영속성 | 기존 원천/Outbox 트랜잭션, 실패 시 checkpoint 미전진, ACK 후 전달 완료 기록과 at-least-once 계약을 유지한다. 스키마·이벤트 버전은 변경하지 않았다. |

Docker `on-failure:3`은 프로세스의 재시도 예산과 별개이며 영구 오류에도 제한된 재시작을 시도한다. 긴 Retry-After·인증·권한 오류가 기록되면 운영자가 Worker를 중지하고 설정/제공자 조건을 확인해야 한다. 재시작을 넘는 대기 상태 영속화·경보 전송·보존 기간 정리는 이번 적용 범위 밖이다. 새 HTTP API가 없어 기존 FastAPI 응답을 일괄 Problem Details로 바꾸지 않았다.

## 기능 검증

- Windows Python 3.13 전체 테스트: **123 통과, 26 건너뜀**. 기존 Starlette deprecation 경고 1건.
- 실제 전용 MySQL의 `test_dart_storage.py`: **5 통과**. 업무 원천 DB는 비우지 않았다.
- Ruff check/format, uv build 통과. DB 영구 오류·일시 장애·알 수 없는 예외·재시도 예산 초기화·시간 예산·한도 응답·혼합 오류 요청 상한·Kafka 권한/timeout 분류를 회귀로 확인했다.
- 이번 실행 정책은 회귀 테스트를 먼저 실행해 실패를 확인하고 수정했다. 새로운 외부 API 수집이나 상시 실행은 시작하지 않았다.

## 전후 실행 비용

제안 목표는 외부 I/O를 제외한 발행 CLI 1회 실행의 p95 10ms 이하다. 같은 Windows/Python에서 합성 DB/발행 어댑터와 StringIO 출력을 사용했다. 10회 워밍업 후 100회, 실행 순서를 반전해 다시 100회 측정했다. 인터프리터 시작·실제 DB/Kafka·실제 제공자 지연은 측정하지 않는다.

| p95 | 변경 전 `f98f7e2` | 변경 후 `5d5b7fe` |
| --- | --- | --- |
| 첫 측정 | 3.330ms | 2.413ms |
| 순서 반전 | 2.398ms | 1.955ms |

제안 예산을 충족했다. 작은 실행 시간 차이로 처리량 개선을 주장하지 않는다. 원시 표본은 `docs/evidence/guidelines-cli-dart-*.json`에 있다. 기존 DB 잠금 전후 검증은 [별도 성능 기록](dart-performance.md)에 보존했다.

```powershell
python tools/benchmark_document_cli.py <불변소스폴더> dart <커밋> <결과JSON경로>
```

## PR 운영

공시 #39를 먼저 리뷰하고 뉴스 #40은 브랜치를 보존한 채 임시로 닫는다. 공시 병합 후 뉴스 브랜치를 최신 develop에 맞추고 공통 파일·통합 테스트를 재검증한 뒤 다시 연다. 상대 팀원 Approve 후 Squash 병합하며 이 작업에서 develop에 직접 병합하지 않았다.

[회사코드 매핑 실제 조회 캡처](assets/dart-pipeline/corporations-sqltools.png)는 사용자가 SQLTools에서 조회해 제공한 `dart_corporations` 화면이다. 공시 본문·첨부파일 저장의 증거가 아니며, 제공자가 종목코드를 주지 않은 회사는 stock_code가 NULL로 저장될 수 있다.
