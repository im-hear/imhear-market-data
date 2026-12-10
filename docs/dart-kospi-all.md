# #35 · 코스피 전체 공시 수집

2026-12-09 요청에 따라 기본 범위를 50개 기업에서 코스피 전체로 확대했다. 수집 완료 후 대기 시간은 기존 300초(5분)이며, 기본 조회 기간은 한국 날짜 기준 오늘과 앞선 2일이다. 과거 전체 이력을 자동 백필하지 않는다.

## 변경과 실패 계약

- CLI에서 `--targets`를 생략하면 목록 파일을 읽지 않는다. 특정 회사만 필요한 경우에만 해당 옵션이나 `--corp-code`를 사용한다.
- 대상 목록 유무와 관계없이 `corp_cls=Y`로 요청하고 응답 시장도 검증한다. 코스닥·코넥스·기타·시장 구분 누락은 정상 저장으로 바꾸지 않는다.
- 전체 수집은 `dart:kospi:all:all`, 개별 회사는 `dart:kospi:all:{회사코드}`로 완료 기록을 분리한다. 기존 전체 시장·50개 목록의 기록과 공시를 삭제하지 않는다.
- 기본 로그의 `targetCount=null`은 기업 수 제한 없음을 뜻한다. 전체 수집에서는 `observed=selected`다. 전체 날짜·페이지 저장 실패 시 완료 기록을 전진시키지 않는다.
- 변경은 메타데이터·원천/Outbox 경로에 한정한다. 본문·첨부·AI 요약·임베딩은 후속이며 이벤트 스키마·DB 스키마는 그대로다.

## 기능·실연동 검증

- `python -m pytest -q`: **144 통과, 27 건너뜀**, 기존 Starlette 경고 1건. 기본 제외 항목은 외부 환경을 요구하는 테스트다.
- 전용 `*_test` DB의 `tests/test_dart_storage.py`: **6 통과**, 기존 전체 시장·선택 목록·코스피 전체의 checkpoint 독립성 포함.
- Ruff 검사·format, `uv build --offline`, Docker 이미지 빌드·수집기/전달기 실제 실행을 확인했다.
- 하루(2026-12-08) 조회: **2페이지·152건**. 기존 18건에 신규 134건을 더하고 같은 범위 재수집의 변경은 0건이었다. 기존 50개 제한 때와 목록 API 호출은 2회로 같았다.
- 상시 수집기 첫 실행: 2026-12-07~09 **7페이지·532건**, 기존 공시 외 377건을 추가했다. 저장된 모든 공시의 시장 구분이 `Y`임을 확인했다.
- 기록 시점의 MySQL 원천 **532건(213개 기업)**, Outbox 532건, 미전달 0건. 공시가 없는 기업을 가짜 레코드로 채우지 않는다.
- 원천 JSON payload 합계 139,498바이트, Outbox JSON payload 합계 458,437바이트다. 인덱스·행·테이블 여유 공간·Kafka·백업을 제외한 값이므로 실제 디스크 사용량이나 연간 용량으로 일반화하지 않는다.

[실연동 기록·컨테이너 상태](evidence/dart-kospi-all-local-2026-12-09.json). 기록 시점은 파일에 UTC로 명시했다. 수집기가 계속 실행되므로 이후 건수는 달라질 수 있다.

## 성능 영향

변경 전도 코스피 전체 페이지를 조회했으므로 목록 API 요청 수는 같고, 저장 대상으로 전달하는 문서가 늘어난다. 기존 합성 재생 도구로 동일한 1,000건(10페이지, 종전 목록의 코드 50개 + 나머지 코드 50개/페이지)을 사용했다. 전은 `2623f64`의 50개 필터, 후는 `ded554d`의 전체 수집이다. worker 소스 해시를 각 결과에 남겼다.

각각 워밍업 10회·표본 100회이며 순서 반전 재측정도 수행했다. 제안된 p95 10ms 예산은 메모리 어댑터의 worker 실행만 대상으로 한다. 네트워크·파싱·MySQL·Kafka는 제외한다.

| 실행 | 50개 제한 p95 | 코스피 전체 p95 | 저장 어댑터에 전달한 문서 |
| --- | --- | --- | --- |
| 전 → 후 | 0.1042ms | 0.0140ms | 500 → 1,000건 |
| 후 → 전 | 0.1319ms | 0.0081ms | 500 → 1,000건 |

두 모드 모두 제안 예산 안이다. 필터 제거의 처리 비용을 확인한 결과이며 실제 DB 저장량 증가를 포함한 처리량 개선을 주장하지 않는다. 실제 DB·API 확인은 위 제한된 실연동 결과로 구분한다.

재현: `python tools/benchmark_dart_targets.py <소스 디렉터리> <커밋> filtered|kospi-all <결과.json>`.

원시 표본: [전](evidence/dart-kospi-all-before.json), [후](evidence/dart-kospi-all-after.json), [후 재측정](evidence/dart-kospi-all-after-repeat.json), [전 재측정](evidence/dart-kospi-all-before-repeat.json).

## 로컬 실행 상태와 중지

검증 후 기존 MySQL·Kafka에 연결한 `dart-collector`, `dart-publisher`를 Docker Compose로 실행했다. 첫 수집과 Outbox 전달 완료, 두 컨테이너 running·재시작 0회를 확인했다. 장기간 연속 운영·PC 절전/네트워크 장애 복구는 이번 확인에 포함하지 않는다. Docker의 기존 `on-failure:3` 정책을 유지한다.

```powershell
docker compose --env-file .env.dart.local -f compose.pipeline.yaml -f compose.documents.yaml -f compose.dart.yaml --profile disclosures logs --tail 20 dart-collector dart-publisher
docker compose --env-file .env.dart.local -f compose.pipeline.yaml -f compose.documents.yaml -f compose.dart.yaml --profile disclosures stop dart-collector dart-publisher
```

Worker를 중지해도 기존 DB·Outbox는 보존된다. 전체 수집 이전 소스로 되돌리려면 해당 커밋의 이미지를 다시 빌드·기동한다. checkpoint 키가 달라 기존 완료 기록을 덮어쓰지 않는다.
