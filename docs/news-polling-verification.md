# 시간대별 수집 검증 · 2026-12-14

기존 PR44의 a9890ff 이후 변경이며 기존 PostgreSQL v1~v4와 원천/Outbox를 보존한다.

- 순수 정책 테스트는 모듈 미구현 실패를 먼저 확인한 뒤32개를 통과시켰다. 이후2026년 전체17개 평일 휴장과 연도 경계를 추가했다.
- 통합 회귀4개에서 기본 CLI·시간대별 성공/재시도·완료 대상 재계산·오류/진행 중 보류 보존 실패를 재현한 뒤 수정했다.
- Windows 실제 PostgreSQL/MySQL 전체359 통과/21 건너뜀.
- Linux 격리 컨테이너358 통과/22 건너뜀. Docker CLI가 없는 컨테이너에서 Compose 검사1개가 추가로 건너뛰며 호스트에서는 통과했다.
- Ruff check/format, wheel/sdist와 Docker 이미지 빌드 통과. wheel에 polling.json·대상 목록·v4 SQL 포함을 확인했다.
- 기존 Starlette/httpx deprecation 경고1건은 남아 있다.
- CLI 잘못된 설정은 제공자/DB 접속 전 오류, Compose 설정 마운트는 읽기 전용이다.

## 측정

Python3.13/Windows + Docker PostgreSQL17.12, 전용 *_test DB, 외부 제공자 호출 없음.
워밍업1회·측정5회, 5표본 nearest-rank p95는 최댓값이며 운영 SLA는 아니다.
[원시 표본](evidence/news-polling-performance-2026-12-14.json), tools/benchmark_news_polling.py로 재현한다.

| 시나리오 | 결과p95 | 목표·판정 |
| --- | --- | --- |
| 기존 고정 주기 계산10000개 | 11.86ms | 비교 기준 |
| 시간대·달력 정책 계산10000개 | 125.06ms | 250ms 미만 통과 |
| PostgreSQL 완료 대상100개 일정 재계산 | 17.14ms | 2초 미만 통과 |

달력 계산 비용은 추가되지만 정한 예산 이내다. 이 계산을 원천 저장 성능 개선으로 주장하지 않는다.
원천 적재·Outbox 저장 경로는 변경하지 않았다.
예상 평일7300/휴장일2400회는 기업당1페이지 가정의 이론값이며 실제 I/O 감소율을 측정한 값이 아니다.

AI 요약 응답은 [제공 확인 기록](news-ai-summary-availability.md)에 남겼다.
현재 API에는 별도 AI 요약 필드가 없어 신규 AI 요약을 저장하지 않았고 제공 패시지 저장은 유지한다.

## 최종 재시작 회귀 보완

정적 리뷰에서 확인한 느린 수집의 시간대 경계·완료된 capped·기존 v3 완료 레코드의
일정 재계산 회귀3개가 실패하는 것을 확인한 후 수정했다.
기존 v1~v4 이력은 보존하고 v5에 last_completed_at만 추가한다.
gap/capped를 전체 수집 성공으로 바꾸지 않으며 진행 중 보류도 유지한다.
기존 불확실한 legacy gap/capped의 실제 완료 시각은 추측하지 않고 기존 기한을 보존한다.

## 실제 운영 적용

2026-12-14 20:05 KST 새 이미지로 교체했다. v5 적용 후 기존 완료100개 대상이 새 정책으로 재계산됐다.
실행 로그는 overnight/3600초이며 다음 기한은100개 모두21:00 KST였다. 오류/정지 대상0개, 설정 마운트 읽기 전용을 확인했다.
[운영 증거](evidence/news-time-bands-runtime-2026-12-14.json). 원천·Outbox를 삭제하지 않았고 다른 수집기는 유지했다.
실제 저장된 최신 검색 응답도 title/link/originallink/description/pubDate만 포함하며, provider-search-snippet 저장을 확인했다.
최종 Linux358 통과/22 건너뜀, Windows359 통과/21 건너뜀과 v5 포함 wheel을 확인했다.
