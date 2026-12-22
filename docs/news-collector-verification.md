# 뉴스 수집 검증 · 2026-12-14

기준 develop `a95d0dd`, 수집기 구현 `6bb2d9d`. Windows Python3.13 + Docker PostgreSQL17.12.
운영 대상은 2026-12-10 관측 목록100개이며 최신 실시간 순위라고 주장하지 않는다.

## 기능·배포

- Windows 전체: PostgreSQL/MySQL 통합 플래그와 전용 *_test DB에서 318 통과, 21 건너뜀.
- Linux Docker 전체: 317 통과, 22 건너뜀. 컨테이너 안 Docker CLI가 없어 Compose 렌더링 검사1개가 추가로 건너뛰어졌다. 호스트에서는 해당 검사 통과.
- 기존 FastAPI/Starlette의 httpx deprecation 경고1개는 남아 있다.
- Ruff check/format 통과. wheel/sdist 빌드 통과.
- wheel에 top100 JSON과 PostgreSQL v3 SQL 포함 확인.
- Compose config 통과, 뉴스 수집기 이미지를 빌드하고 기존 프로젝트에 news-collector만 추가 실행.
- DART·MySQL·Redis·Kafka 컨테이너를 삭제하거나 볼륨을 초기화하지 않았다.

## 실제 수집

[첫 실행 증거](evidence/news-live-collection-2026-12-14.json):
100개 시도, 98개 완료, 2개 `unstable-order`로 재시도 예약, capped0, 요청 예약123회.
첫 명령은 부분 성공을 나타내는 종료 코드2였다. API 페이지 순서가 수집 도중 바뀌면 완전한 성공으로 처리하지 않는다.

원천 기사77,790→79,668, 종목 연결138,477→143,049, Outbox138,721→143,293.
페이지가 저장된 뒤 후속 페이지에서 실패한 기업의 부분 적재도 이 증가분에 포함된다.
따라서 성공 기업 집계의 changed/events와 전체 테이블 증가분은 같지 않을 수 있다.

이후 Docker watch가 실패한 두 기업만 재시도해 2개 모두 완료했다.
[운영 상태 증거](evidence/news-runtime-2026-12-14.json)에 저장된 다음 실행 시각·성공/오류 상태를 남겼다.
일정은 재시작해도 유지하며 가상 시계 테스트에서 599초 미실행/600초 재실행을 확인했다.
실제 다음 주기 실행과 재시작 여부는 아래 운영 기록으로 구분한다.

현재 범위는 PostgreSQL/Outbox 적재까지다. 이번에 뉴스 Publisher·사용자별 알림은 시작하지 않았다.
이전부터 존재한 검색 스냅샷 누락7건은 변경하지 않았다.

## 성능

외부 API 부하 검사 없이 전용 `imhear_documents_restore_test` DB에서 워밍업1회, 측정5회.
5개 표본의 nearest-rank p95는 최댓값이며 운영 SLA나 통계적으로 입증된 개선을 뜻하지 않는다.

| 시나리오 | 기준 develop | 변경 후 | 목표·판정 |
| --- | --- | --- | --- |
| 대상100개 due조회·started/succeeded 저장 | 신규 기능 | p95 806.67ms | 2,000ms 미만 통과 |
| 기사100개 원천 적재 | p95 930.95ms | p95 858.24ms | 2,000ms 미만, 동일 저장 경로의 회귀 없음 |
| Publisher 동작 중 다른 연결의 원천 저장 | p95 11.95ms, 차단0/5 | p95 28.43ms, 차단0/5 | 1,000ms 미만, 동시 저장5/5 성공 |

차이는 측정 잡음·로컬 Docker 부하를 포함한다. 성능 개선을 주장하지 않는다.

```powershell
# DOCUMENT_PG_*를 전용 *_test DB로 설정한 뒤
uv run python tools/benchmark_news_schedule.py docs/evidence/news-schedule-performance-2026-12-14.json
# 기존 도구의 환경/실행 방법은 documents-postgresql-performance.md 참고
```

[일정 원시 표본](evidence/news-schedule-performance-2026-12-14.json),
[기준 원천 표본](evidence/news-source-baseline-2026-12-14.json),
[변경 후 원천 표본](evidence/news-source-performance-2026-12-14.json).

개인별 알림, 기사 본문·AI 요약·임베딩, 장기간 공백 자동 백필은 검증 대상이 아니다.

## 최종 리뷰 보완과 재검증 (c24863c)

- 리뷰에서 재시작 cooldown, 자정 예산, 503 대기, 긴 공백, 유휴 재연결 예산, 진행 중 대상 승계, 중단 코드의 경계를 재현했다. 추가 회귀9개가 실패하는 것을 확인한 뒤 수정했다. HTTP 직전 세션 확인 테스트도 추가했다.
- 새 v4는 이미 적용한 v3를 수정하지 않고 추가한다. 기존 기사/Outbox 데이터는 삭제하지 않았다.
- 최종 Windows318 통과/21 건너뜀, Linux317 통과/22 건너뜀. Ruff와 wheel/sdist 및 Docker 이미지 빌드 통과. wheel에 v4 SQL 포함 확인.
- 최종 일정100개 p95 822.57ms, 기사100개 p95 931.01ms, 발행 중 원천 저장 p95 12.85ms 및 차단0/5. 기준 develop 930.95ms와 비교해 기존 예산 이내이며 성능 개선 주장은 하지 않는다. [최종 원천 표본](evidence/news-source-final-performance-2026-12-14.json).
- 실제 수집기는 첫 적재 이후 다음10분 주기에도 실행됐다. v4 스키마 적용 후 새 이미지로 교체했고, 중복 리더 차단·재시작 후 일정100개 보존을 다시 확인했다.
- 긴 공백은 보수적인 바깥 경계로 기록하며 백필 검증 후 명시 해제한다. 불확실한 진행 중 대상은 최대30분 보류한다. 공급자 GET의 exactly-once는 보장하지 않으며 저장 멱등성을 유지한다.
