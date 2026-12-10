# 뉴스·공시 PostgreSQL 이관 검증 · 2026-12-10

이슈 #41, 기준 develop cf97353. 실제 로컬 Docker를 전환했다.
[전체 복사 검증](evidence/documents-postgresql-copy-2026-12-10.json),
[재개 후 상태](evidence/documents-postgresql-runtime-2026-12-10.json)를 공개 가능한 건수·해시만으로 기록했다.

| 테이블 | MySQL 보존 / 복사 시 건수 |
| --- | ---: |
| dart_disclosures | 704 |
| dart_outbox | 706 |
| dart_checkpoints | 3 |
| dart_corporations | 120,172 |
| naver_news_documents | 77,790 |
| naver_news_symbols | 138,477 |
| naver_news_search_snapshots | 138,470 |
| naver_news_outbox | 138,721 |
| naver_news_checkpoints | 827 |
| naver_news_budget | 3 |

10개 테이블의 PK 정렬 전체 내용 SHA256·건수·발행 상태를 대조했다.
최초 v1 이관에서 Outbox는 본문 문자열을 그대로 복사했다. 당시 JSONB 메타데이터는 객체 기준, 날짜/시각은 DATE/UTC 기준으로 비교했다.
뉴스의 기존 검색 스냅샷 누락 7개도 원천과 동일하게 보존했다. 이관에서 새로 생긴 누락이 아니며 근거를 추측해 채우지 않았다.
해당 과거 기사를 후속 수정할 때는 원래 검색 근거를 재확보해야 한다.

## 수행 결과

- 공시 collector/publisher만 정지했다. MySQL·Kafka·Redis와 시세 서비스는 변경하지 않았다.
- source READ 잠금에서 백업을 완성했다. 업무 데이터 백업은 저장소 밖 로컬 tasks/backups에 보관한다.
- 첫 COPY는 기본 15초 제한으로 중단됐고 대상 10개 테이블이 모두 0건으로 rollback된 것을 확인했다.
- 대량 이관 트랜잭션에만 10분 제한을 적용하고 완성된 백업에서 다시 복구해 전체 검증을 통과했다.
- 다음 이벤트 번호는 전환 직전 공시 707, 뉴스 141529로 원본과 일치했다.
  원래 백업 manifest의 DART nextIdentity=627은 캐시된 값이며 원본 증거를 수정하지 않았다.
  실제 MAX(id)+1=707이므로 복구·대조에 적용한 유효 다음 ID는 max(627,707)=707이다.
  통계 만료를 0으로 설정해 새로 읽은 MySQL 다음 ID도 707이었다. 현재 도구는 MAX(id)+1을 함께 검사하고
  대상 시퀀스가 유효 다음 ID와 정확히 같은지 검증한다. rollback된 INSERT/nextval로 앞선 경우도 불일치다.
- 기존 발행 완료 상태를 유지했다. 전환 직후 news publish --once는 published=0이었다.
- 공시 PostgreSQL collector를 300초 주기로 재개했다. 첫 실행은 7페이지·540개 관측·변경 10건, 4,474ms였다.
- 새 공시 10건이 PostgreSQL에 저장·발행된 뒤 공시 714건/Outbox 716건이며 두 도메인 pending=0을 확인했다.
- 뉴스 정기 수집은 켜지 않았고 이관 중 뉴스 외부 API 호출은 0회다.
- 앱 역할의 superuser/createdb/createrole은 모두 false다. 관리자 설정은 Worker에 넣지 않는다.

PostgreSQL에 새 데이터가 쌓이기 시작했으므로 이제 과거 MySQL로 단순 전환하면 새 데이터가 유실된다.
복귀하려면 새 PostgreSQL 데이터를 먼저 보존·이전해야 한다. MySQL 원본과 로컬 백업은 삭제하지 않았다.

## 검사와 남은 범위

Windows와 Linux Docker 전체 회귀가 각각 262 passed / 21 skipped. 스킵은 이번 문서 변경 밖의 별도 인프라 검사다.
문서의 MySQL·PostgreSQL 및 복사/복구 7개 검사는 실제 전용 DB에서 수행했다.
기존 Starlette/httpx deprecation warning 1개는 남아 있다.
[성능 비교](documents-postgresql-performance.md), [실행·DataGrip·복구 안내](documents-postgresql.md)를 참고한다.

공시 첨부·기사 본문·AI 요약·pgvector/RAG·알림 Consumer·AWS 공용 DB는 이번 범위가 아니다.


## v2 호환 보완과 원본 증거

위 복사·운영·성능 수치는 최초 JSONB v1 전환 당시 기록이다. v2는 세 payload 열을 JSON으로 바꿔
알 수 없는 raw 필드의 U+0000 문자열까지 보존하며 Outbox TEXT 직렬화는 유지한다. v1 SQL/checksum,
기존 공개 증거 파일은 수정하지 않는다. v1→v2 데이터 보존·재실행·버전별 checksum·DDL 제한과
DART/뉴스 NUL 저장·발행, MySQL→PostgreSQL 복사/rollback/백업 복구는 전용 *_test DB 회귀로 확인한다.
실제 업무 DB의 v2 적용·재시작·최종 성능 재측정 결과는 적용 후 별도로 기록한다.


## 실제 v2 적용과 최종 재개

공시 Worker 둘을 정상 종료한 뒤 v2를 적용했다. 10개 테이블의 전후 건수와 PK 순서의 payload/row 해시가 일치했다.
DDL 적용은 18.199초였으며, 공시·뉴스 두 도메인 모두 version=2와 payload JSON 타입을 확인했다.
[실제 v2 전후 비교](evidence/documents-postgresql-schema-v2-2026-12-10.json).

새 이미지의 수집기에만 공시 키가 있고 발행기에는 제공자 키가 없음을 환경 변수 **이름만** 비교해 확인했다.
두 Worker 모두 MYSQL_*와 POSTGRES_* 관리자 설정이 없으며 DOCUMENT_PG_* 앱 설정을 사용한다.
첫 v2 수집도 성공했고 변경 5건을 저장·발행했다. 당시 공시 749건, 뉴스 77,790건, 두 Outbox pending=0이었다.
[최종 실행과 설정 경계](evidence/documents-postgresql-runtime-v2-2026-12-10.json).

최종 원천 JSON 형식의 [성능 결과](documents-postgresql-performance.md)도 별도로 재측정했다.
뉴스 정기 수집은 시작하지 않았다. 전체 60분·관심/보유 장중 5분 권장은 후속 설계이며 이번에 설정을 변경하지 않았다.

최종 보완 후 Windows 277 passed / 21 skipped, Linux Docker 276 passed / 22 skipped를 확인했다.
Linux 컨테이너에는 Docker CLI가 없어 Compose 설정 검사 1개를 건너뛰었고, 해당 검사는 Windows 호스트에서 합성 설정으로 통과했다.
나머지 스킵은 이번 문서 변경 밖의 별도 인프라 검사이며 기존 Starlette 경고 1개는 유지된다.
