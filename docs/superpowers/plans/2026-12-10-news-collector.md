# 뉴스 10분 수집 Implementation Plan

> **For agentic workers:** Use executing-plans. Implement here task by task with TDD and one whole-branch review.

**Goal:** 주요 100개 기업을 600초 주기로 수집하고 PostgreSQL/Outbox까지 검증한다.
**Architecture:** 기존 client/worker/store 재사용. watch orchestration과 일정 저장을 뉴스 도메인에 추가한다.
**Tech Stack:** Python 3.13, psycopg 3, PostgreSQL 17, httpx, pytest, Docker Compose.
**Spec:** ../specs/2026-12-10-news-collector.md

## Global Constraints
- 최종 사용자 범위는 수집까지만, Java/frontend 변경 없음.
- PostgreSQL v1/v2 및 기존 이벤트 계약 보존, v3와 최종 검토의 추가 v4를 적용하며 기존 이력은 수정하지 않음.
- 비밀값 미출력·미추적, 실제 검증 외 provider 부하 검사 없음.
- 최신 develop a95d0dd에서 분기. 단계별 [태그] #43: 한글 커밋.

## Review Focus
- 한 기업이 실패해도 나머지 기업이 수집되고 부분 성공이 명확해야 함.
- 이미 실행한 대상의 next_run_at이 재시작 후 보존되어야 함.
- 연결 손실과 leader 경합이 중복 수집/저장으로 이어지지 않아야 함.
- 하루 예산/한국 자정과 429는 빠른 반복 호출을 만들지 않아야 함.
- 중단·capped·긴 공백은 완전한 수집 성공으로 표시하지 않아야 함.

## Tasks
- [x] 100개 기업 순위 필터/중복/출처 검증 테스트 red → universe.py 및 운영 목록 생성 → green → 커밋
- [x] 일정 v3/상태 저장/lock/일정 계산 테스트 red → schedule_store.py와 scheduler.py 구현 → 실제 PG green → 커밋
- [x] watch CLI/기업별 실패·재시도·예산·종료 HTTP fixture 테스트 red → 기존 collector 연결 → green → 커밋
- [x] Compose 기본 watch600/운영 설정/문서와 관측 연결 → 전체 회귀·성능·패키지·Docker 검증
- [x] 실제 DB v3 적용/100개 기업 수집/중복 재처리·일정 보존 확인 → 운영 시작/증거 기록
- [ ] 전체 브랜치 리뷰·수정·한글 커밋·푸시·develop PR

## Files and Interfaces
- news/universe.py: select_top_companies(pages, allowed, limit=100) -> targets/evidence, fixed-rank validation.
- news/kospi-top100.json: 기존 read_targets 형식의 100개 기업.
- news/postgres_schema_v3.sql: naver_news_collection_state 일정/관측 저장.
- news/schedule_store.py: 동일 source 연결의 leader/session lock, 등록/대상 상태/시작/결과/오류 저장.
- news/scheduler.py: 순수 600초 tick·재시도·한국 자정 계산과 수집 orchestration.
- news/__main__.py: watch 옵션·수명 연결; collect/publish/init 기존 계약 유지.
- tests/test_news_universe.py, test_news_schedule.py, test_news_schedule_store.py, test_news_watch.py.
- compose.news.yaml, docs/news-collector.md, evidence/*: 운영·실제 검증.

## Performance
합성 100개 대상 일정 조회/상태 변경 한 cycle의 p95 2초, source 저장은 기존 예산 100개 기사 p95 2초/2종목 수정 3초를 유지한다.
워밍업 1회·5회 표본, 외부 API 호출 없이 전용 DB에서 측정한다. 실제 네트워크 수집 시간은 별도 기록한다.
