# 예외처리 기준

기준일: 2026-12-08. 신규/변경 HTTP API와 내부 실행의 기본 계약이다. 기존 응답 형식은 소비자 선행 대응·계약 테스트 후 점진 전환한다. 이 문서 작성만으로 현재 코드의 예외처리가 전환됐다고 간주하지 않는다.

## 분류와 처리 책임

- 예상 가능한 입력·권한·업무 거절은 안정된 오류 코드로 표현한다. 네트워크·제공자·DB 장애는 adapter가 원인을 보존해 분류하고, 호출 사용 사례가 복구·재시도 여부를 결정한다.
- 예외는 복구할 수 있거나 계층의 계약으로 번역해야 하는 곳에서만 잡는다. catch(Exception)/except Exception은 최종 API/worker 경계에서 실패 응답·로그·격리를 마무리할 때 사용한다. 개별 업무에서 성공으로 삼키지 않는다.
- 내부 기술 예외를 다른 계층으로 옮길 때 cause를 유지한다(Java cause, Python raise ... from ...). 예상 가능한 없음은 Optional/명시 상태로 처리하고 예외를 정상 분기·검색 루프로 사용하지 않는다.
- 새 오류는 코드·발생 조건·HTTP 상태·공개 문구·복구 행동·retry 정책과 테스트를 함께 추가한다. 비밀·외부 원문을 error message에 보관하지 않는다.

## HTTP 응답: RFC 9457 Problem Details

Content-Type은 application/problem+json, 실제 HTTP status와 body.status는 일치시킨다. 모든 오류를 200과 success=false로 감싸지 않는다. 다음은 ImHear의 확장 필드 계약 예다.

```json
{
  "type": "about:blank",
  "title": "Conflict",
  "status": 409,
  "detail": "주문 내용이 변경되었습니다. 최신 내용을 확인해 주세요.",
  "instance": "/api/order-drafts/example",
  "code": "ORDER_DRAFT_VERSION_CONFLICT",
  "traceId": "opaque-server-generated-id",
  "retryable": false
}
```

- type/title/status/detail/instance는 RFC 필드다. type=about:blank이면 title은 HTTP 상태의 표준 의미를 사용한다. code는 UPPER_SNAKE_CASE인 안정된 기계 계약이며 문구 변경과 분리한다.
- detail은 안전한 한국어 안내, traceId는 서버 발급 추적값, retryable은 같은 작업의 자동 재시도를 허용하는 정책 값이다. true여도 횟수/시간·멱등성 검증은 별도로 필요하다.
- validation은 fieldErrors: [{field,code,message}]를 추가한다. 거절한 실제 값·비밀번호·계좌·토큰·SQL·내부 호스트·stack trace는 포함하지 않는다.
- instance/traceId에 사용자 비밀이나 query string을 넣지 않는다. 알 수 없는 예외는 INTERNAL_ERROR와 일반 안내만 공개한다. 금융/인증 오류 응답은 Cache-Control: no-store를 기본으로 한다.
- 기존 {code,message} 응답을 한 PR에서 일방 교체하지 않는다. 소비자 호환·전환 순서·OpenAPI 오류 예·contract test를 먼저 준비하고 제거 시점을 명시한다.

| HTTP | 적용 조건                               | 대표 코드·조치                                                          |
| ---- | --------------------------------------- | ----------------------------------------------------------------------- |
| 400  | JSON/타입/범위·필수 입력 검증           | INVALID_REQUEST / 기존 INVALID_MARKET_QUERY, 입력 수정                  |
| 401  | 미인증·세션 만료                        | AUTHENTICATION_REQUIRED / SESSION_EXPIRED, 재로그인                     |
| 403  | 인증됐지만 권한 부족·CSRF 거부          | ACCESS_DENIED / CSRF_INVALID, 권한/세션 확인                            |
| 404  | 대상 없음 또는 존재 숨김 정책           | RESOURCE_NOT_FOUND, 대상 확인                                           |
| 409  | 버전·상태·고유성 충돌                   | ORDER_DRAFT_VERSION_CONFLICT / IDEMPOTENCY_KEY_REUSED, 최신 상태 재확인 |
| 422  | 형식은 유효하지만 업무 조건 불충족      | INSUFFICIENT_FUNDS 등, 조건 변경                                        |
| 429  | 이 서비스의 요청 한도 초과              | RATE_LIMITED, 가능한 경우 Retry-After                                   |
| 502  | 의존 서비스의 잘못된 응답/프로토콜      | UPSTREAM_INVALID_RESPONSE, 조회는 제한 재시도 검토                      |
| 503  | 의존성/서비스 일시 이용 불가            | MARKET_UNAVAILABLE / DEPENDENCY_UNAVAILABLE                             |
| 504  | 게이트웨이 역할에서 의존 응답 시간 초과 | UPSTREAM_TIMEOUT, 변경 작업은 결과 확인 우선                            |
| 500  | 예상 못한 내부 결함                     | INTERNAL_ERROR, traceId로 조사                                          |

이 표 외 표준 405/406/415 등 프레임워크 HTTP 오류도 본래 의미를 보존하고 같은 응답 형식으로 정규화한다. 외부 제공자의 인증 실패를 사용자 세션 401로 오인 변환하지 않는다. 조회 목록 0건은 200+빈 목록이며 장애와 구분한다. 자원 존재/회원 존재를 숨겨야 하는 API는 일관된 공개 응답을 사용한다.

## 재시도·주문·스트림

- 재시도는 일시 장애와 안전성이 입증된 작업에만 한다. timeout·최대 시도·전체 deadline·exponential backoff+jitter를 설정에서 명시하고 다중 계층 재시도 증폭을 막는다. 한 계층이 주 책임을 가진다.
- Retry-After와 provider 한도를 존중한다. 입력·권한·업무 거절·영구 파싱 오류는 자동 재시도하지 않는다.
- 변경 요청은 멱등성 키·영속 실행 상태·결과 조회 계약이 있어야 재시도를 검토할 수 있다. timeout을 실패 확정으로 단정해 새 주문을 만들지 않는다.
- 응답 유실 시 접수·체결·실패·결과 미확인을 구분한다. 사용자 취소와 네트워크 단절도 주문 취소 완료가 아니다.
- 스트림은 시작 전 HTTP 오류와 시작 후 오류 이벤트를 구분한다. 실패/부분 성공/중지 최종 상태와 추적 ID를 유지한다.

## 로그·관측·검증

- 동일 실패의 stack trace는 최종 처리 경계에서 한 번 기록한다. 중간 번역 계층은 cause와 context를 보존한다. 비동기 단계는 traceId/requestId/runId/eventId로 연결한다.
- 예상된 입력/업무 거절은 DEBUG/INFO, 반복 인증 실패·한도/재시도·부분 장애는 WARN 또는 집계 메트릭, 예기치 않은 결함·최종 기술 실패는 ERROR를 기본으로 한다. 사용자/계좌 식별자를 메트릭 label로 쓰지 않는다.
- 로그는 code·처리 단계·안전한 추적 ID·소요 시간·재시도 횟수를 남긴다. 요청/응답 body 전체·음성·대화·증권사 payload를 자동 로깅하지 않는다.
- 정상/실패/취소·권한·입력 오류·의존 timeout·부분 성공·예상 못한 오류를 검사한다. status·code·응답 schema·민감값 비노출과 재시도/중복 효과를 검증한다.

## Worker·수집기 구현 규칙

- provider adapter는 인증/한도/일시 통신/파싱/영구 데이터 오류를 typed exception으로 변환한다. worker가 재시도·격리·중단을 결정하고 storage/parser 안에서 오류를 삼키거나 다음 offset으로 임의 진행하지 않는다.
- 일시 통신/DB 연결 오류는 재시도 한도·backoff 안에서 처리한다. key/IP/권한·스키마 비호환·잘못된 설정은 실패 상태와 경보로 종료/정지하고 무한 재연결하지 않는다.
- poison event는 원천 식별자·분류·시도 횟수·schema version과 함께 보안 정책에 맞춰 격리한다. offset을 진행하려면 격리 기록의 내구성과 승인된 재처리 계약을 먼저 확인한다. 원문 비밀값을 DLQ·로그에 복사하지 않는다.
- 페이지 저장/DB commit 실패 시 checkpoint/offset을 전진시키지 않는다. 재처리는 같은 원천 ID로 수행하며 중복 저장을 막는다. batch 일부 실패 시 전체/부분 rollback과 재시도 범위를 명시한다.
- Redis/색인 오류가 권위 있는 MySQL 저장 성공을 없애지 않게 한다. 실패 상태·재처리 작업·경보를 남기고 캐시/검색은 지연/사용 불가로 표시한다. 필수 후속 저장과 재구축 가능한 파생 작업을 구분한다.
- CLI는 설정/실행 실패에 non-zero exit를 사용한다. 정상 무수신·조회 결과 없음은 실패와 구분한다. HTTP 노출 시 동일 ProblemDetail 계약을 사용한다.
- DB 성공 후 offset 실패, 재접속·backpressure·격리/재처리·종료 flush를 재현한다. 격리/누락 수를 메트릭에 포함하고 무손실로 과장하지 않는다.

## 근거

[RFC 9457](https://www.rfc-editor.org/rfc/rfc9457.html),
[Spring 오류 응답](https://docs.spring.io/spring-framework/reference/web/webmvc/mvc-ann-rest-exceptions.html),
[FastAPI 예외 처리](https://fastapi.tiangolo.com/tutorial/handling-errors/).
프레임워크 제공 기능에 ImHear의 상태/코드/사용자 안내 정책을 더한 팀 계약이다.
