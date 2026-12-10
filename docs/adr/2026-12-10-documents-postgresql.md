# 뉴스·공시 PostgreSQL 이관 결정 · #41

## 합의한 범위
뉴스·공시 원천, 기업 매핑, 검색 스냅샷, checkpoint, 호출 예산, Outbox를 PostgreSQL로 옮긴다.
시세·사용자·계좌·주문·체결은 기존 MySQL에 유지한다. 본문/요약/임베딩/RAG는 후속이다.
기존 데이터·이벤트 계약을 보존하고 이관 검증 뒤 로컬 Worker를 전환한다. MySQL 원본을 삭제하지 않는다.

## 선택과 대안
- MySQL 원천 + PostgreSQL 색인만 추가: 전환 비용은 작지만 향후 문서 도메인이 두 저장소로 나뉜다.
- 문서 도메인 전체 PostgreSQL: 이번 선택. 원천과 Outbox를 같은 DB 트랜잭션으로 유지하고 향후 pgvector 확장 가능.
- 서비스 전체 PostgreSQL: 거래·시세 변경 범위가 커 이번에 하지 않는다.

## 구현 결정
- PostgreSQL 17.12, psycopg 3, 문서 전용 연결 설정 DOCUMENT_PG_*를 사용한다.
- 최초 v1 이관의 JSON 메타데이터는 JSONB였다. v2는 세 document/snapshot payload 열을 PostgreSQL JSON으로 바꿔 원천 JSON의 이스케이프된 U+0000도 보존한다. Outbox는 JSON 객체 검증이 있는 TEXT로 기존 직렬화 문자열을 유지하며 DART 검증식도 json_typeof(payload::json)으로 바꾼다. 적용된 v1 SQL/checksum은 수정하지 않는다.
- 뉴스와 공시의 기존 MySQL 어댑터는 복사·비교·복귀 검증용으로 보존하고 CLI는 PostgreSQL 어댑터를 사용한다.
- 문서/Outbox/checkpoint/호출 예산은 PostgreSQL에서 트랜잭션 처리한다. 세션은 UTC·READ COMMITTED다.
- Publisher는 세션 advisory lock으로 직렬화하며 네트워크 대기 중 행/범위 잠금을 보유하지 않는다.
- 버전·ID·Kafka topic/key·searchMatches/changeDetectedBy는 불변이다.
- worker 정지와 원천 읽기 잠금으로 복사 중 일관성을 확보하고 대상 빈 상태·복사 건수/내용 해시·발행 상태·시퀀스를 검증한다.
- 이관 전 백업과 MySQL 원본을 보존한다. 이미 발행한 이벤트는 다시 발행하지 않는다.
- 앱 DB 소유 역할 하나가 두 도메인의 DDL·DML을 수행하며 superuser/createdb/createrole은 부여하지 않는다. publisher별 DB 역할 분리는 이번 범위가 아니다.
- 제공자 env 파일은 Compose 보간에만 사용하고 수집기에 필요한 키만 명시적으로 주입한다. publisher는 앱 PostgreSQL 설정·Kafka 연결만 받는다.
- 로컬 PostgreSQL에서 먼저 완성한다. 유료 AWS 리소스 생성은 이번 범위에 없다.

## 운영 경계
이관 중지 구간을 허용한다. 오래된 MySQL로 단순 복귀 가능한 시점은 PostgreSQL에 새 쓰기를 시작하기 전이다.
전환 후 복귀에는 PostgreSQL의 추가 데이터를 보존·이전해야 한다. 이를 무시한 자동 역전환은 제공하지 않는다.
pgvector 확장 설치와 RAG 동작은 이관 완료의 조건으로 포함하지 않는다.
