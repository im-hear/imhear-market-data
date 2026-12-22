# 뉴스·공시 PostgreSQL 이관 구현 계획

Spec: ../../adr/2026-12-10-documents-postgresql.md
기준: origin/develop cf97353, 이슈 #41. 기존 뉴스 v1 계약 보완 포함.

## 제약
- 시세/거래 MySQL 불변, 문서 원천/Outbox/checkpoint/예산을 함께 전환
- 기존 문서/버전/종목 연결/원천 및 조회 시각/이벤트 ID/발행 상태 보존
- 업무 DB를 테스트에 사용하거나 기존 데이터를 삭제하지 않음
- 합성 테스트 → 실제 복사·검증 → Worker 전환 순서, 중요한 단계마다 한글 커밋
- 수집 300초, 기존 주기·정렬·중복·한도·오류 경계 유지
- 별도 *_test DB, no external provider load testing
- 증거에 비밀값을 출력하지 않음

## 작업
- [x] 공통 연결·PostgreSQL 이미지·psycopg·버전 마이그레이션·잠금/발행 도구와 오류 분류 준비
- [x] 뉴스 PostgreSQL 어댑터·스키마·실제 DB 회귀(복수 검색어/역순/수정/동시성/예산/rollback) 구현
- [x] 공시 PostgreSQL 어댑터·스키마·실제 DB 회귀(버전/정정/기업 매핑/checkpoint/rollback/발행) 구현
- [x] CLI·Compose·환경 예시·CI 연결 및 소비 계약/공통 지침 갱신
- [x] 백업·원천 읽기 잠금·복사·내용 해시 대조·시퀀스 복구 도구와 실패/재실행 검사
- [x] 전체 테스트·실제 PostgreSQL·전후 성능·패키지·이미지 검증
- [x] 기존 DART Worker 정지 → 백업·이관·검증 → PostgreSQL DART 5분 재개
- [x] 뉴스는 기존처럼 일회성 적재 상태 유지, PostgreSQL publisher의 pending 상태 검증
- [x] 문서·DataGrip 연결 안내·실연동 증거·커밋·develop 대상 PR 정리

## 공유 인터페이스
documents/postgres.py는 connect(), migrate_schema(db, domain, path), publish_outbox(db, sender, table, lock_name, batch_size)를 제공한다.
connect()는 psycopg dict_row, UTC, READ COMMITTED, autocommit=False다.
migrate_schema()는 optional version=1 인자로 domain/version별 파일 checksum과 전역 advisory transaction lock을 사용한다. v1은 보존하고 v2를 순서대로 적용한다.
publish_outbox()는 session advisory lock으로 순서를 유지하고 ACK 후 전달 완료 표시한다.
도메인 어댑터는 dart/postgres.py와 news/postgres.py에서 기존 클래스와 같은 메서드 이름/반환값을 제공한다.
DDL은 각 도메인의 postgres_schema.sql, 통합 테스트는 test_dart_postgres.py/test_news_postgres.py로 분리한다.
최초 v1 JSONB 이관 후, v2는 원천 JSON 호환성을 위해 PostgreSQL JSON 및 psycopg Json으로 쓰고 dict로 읽는다. Outbox TEXT는 기존 send(bytes) 계약을 유지한다.

## 검증·성능
고정 합성 100건, 워밍업 1회·5회 표본, 저장/재생/2종목 수정·발행 중 다른 연결 저장을 비교한다.
기존 제안 예산은 신규/재생 p95 2초, 2종목 수정 3초, 발행 중 다른 연결 저장 1초·5/5 성공이다.
실제 이전은 각 테이블의 PK 정렬 전체 내용 해시·건수·published/pending 집계·다음 ID를 비교한다.
스냅샷·원문이 원래 없었던 항목을 이관 도중 합성하지 않는다.
