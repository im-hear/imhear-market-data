# 뉴스·공시 PostgreSQL 운영 · #41

뉴스·공시 10개 테이블은 PostgreSQL 17.12가 원천이다. 시세·봉·사용자·거래 MySQL은 그대로 사용한다.
[결정과 복귀 경계](adr/2026-12-10-documents-postgresql.md), [이관 증거](evidence/documents-postgresql-copy-2026-12-10.json)를 함께 확인한다.

## 연결과 설정

| 항목 | 로컬 값 |
| --- | --- |
| DataGrip 드라이버 | PostgreSQL |
| Host / Port | 127.0.0.1 / 15432 |
| Database / User | imhear_documents / imhear_documents |
| Password | 추적되지 않는 .env.documents.local의 DOCUMENT_PG_PASSWORD |
| SSL | 로컬 disable. 원격에서는 인증서와 verify-full을 설정한다. |

Docker 내부 Worker는 postgres:5432를 사용한다. 호스트 도구는 15432를 사용한다.
DB 포트는 loopback에만 공개한다. D 드라이브에 설정된 Docker 디스크·volume을 사용한다.

- 앱 접속 예시: config/documents.env.example → .env.documents.local. 비밀번호는 별도로 설정한다.
- 컨테이너 최초 설정 예시: config/postgres-bootstrap.env.example → .env.postgres.local.
- POSTGRES_* 관리자 설정은 DB 컨테이너에만 넣는다. Worker는 DOCUMENT_PG_* 앱 계정만 사용한다.
- 최초 빈 DB에서는 관리자 연결로 아래 SQL을 실행한다. 자리표시자는 로컬에서 정한 값으로 바꾸고 실행 파일을 추적하지 않는다.

~~~sql
CREATE ROLE imhear_documents LOGIN PASSWORD '<로컬에서 정한 앱 비밀번호>';
CREATE DATABASE imhear_documents OWNER imhear_documents;
CREATE DATABASE imhear_documents_test OWNER imhear_documents;
~~~

이미 초기화된 로컬 DB에서는 다시 실행하지 않는다. 테스트는 별도 이름이 _test로 끝나는 DB만 허용한다.
앱 역할은 이 DB의 소유자로 뉴스·공시 두 도메인의 DDL·DML을 수행한다. superuser/createdb/createrole 권한은 없으며 publisher별 DB 역할 분리는 이번 범위가 아니다.

## 현재 작업 트리에서 실행

API 설정 파일에는 해당 제공자의 키를 둔다. uv의 --env-file로 앱 DB 설정을 함께 주입한다.
셸에 이미 설정된 값이 우선한다. 자격 증명을 콘솔에 출력하지 않는다.

~~~powershell
uv sync --frozen
uv run --env-file .env.documents.local python -m imhear_market_data.dart --env-file .env.dart.local init
uv run --env-file .env.documents.local python -m imhear_market_data.news --env-file .env.news.local init
uv run --env-file .env.documents.local python -m imhear_market_data.dart --env-file .env.dart.local collect --once
uv run --env-file .env.documents.local python -m imhear_market_data.dart --env-file .env.dart.local publish --once
~~~

일회성 검증 뒤 공시는 collect --interval 300으로 재개한다. 뉴스의 코스피 최근 7일 적재는 기존 일회성 실행 상태를 유지한다.
뉴스 정기 수집은 이관만을 이유로 켜지 않는다. publisher --once는 100개까지 발행하며 pending이 남으면 반복 실행한다.

~~~powershell
docker compose --env-file .env.dart.local -p imhear-data-v1 -f compose.pipeline.yaml -f compose.documents.yaml -f compose.dart.yaml --profile disclosures up --build -d postgres dart-collector dart-publisher
~~~

제공자 파일은 Compose의 `--env-file <파일>`로 읽는다. DART와 뉴스를 같이 실행하면
`--env-file .env.dart.local --env-file .env.news.local`을 함께 지정한다. 이 파일들은 보간에만 쓰며
서비스 env_file로 넣지 않는다. 수집기는 DART_API_KEY 또는 NAVER_NEWS_CLIENT_ID/NAVER_NEWS_CLIENT_SECRET만
명시적으로 받는다. Publisher에는 제공자 키와 이전 MYSQL_*를 넣지 않는다.
앱 DB 파일은 DOCUMENTS_ENV_FILE, DB 최초 설정은 POSTGRES_ENV_FILE로 절대경로를 지정할 수 있다.
.env.documents.local에는 DOCUMENT_PG_* 앱 설정만 둔다. POSTGRES_* 관리자 설정은 DB 컨테이너만 받는다.
실제 compose config 출력에는 비밀값이 포함될 수 있으므로 --quiet로 검사한다.
`uv run pytest tests/test_document_compose.py`는 합성 env 파일로만 Compose를 렌더링해 주입된 키 경계를 확인한다.
down --volumes / --remove-orphans는 사용하지 않는다.

## 스키마 v2 JSON 호환 업그레이드

최초 v1 이관은 JSONB로 수행했다. v2는 공시 문서·뉴스 기사·검색 스냅샷의 payload를 PostgreSQL JSON으로
변경하고, DART Outbox TEXT의 객체 검증도 json_typeof(payload::json)으로 바꾼다. 원천 JSON 문자열의
이스케이프된 U+0000을 제거하거나 치환하지 않고 보존하기 위한 변경이다. SQL 제목 열에 저장하는 DART report_nm의 NUL은
파서에서 명시적으로 거부한다. JSON에만 저장하는 회사명·raw 추가 필드는 그대로 보존한다. TEXT 열은 NUL을 저장할 수 없기 때문이다.

v1 SQL과 checksum은 그대로 유지한다. init은 domain/version별 checksum을 확인하고 v1 다음 v2를 적용한다.
Worker를 정지한 뒤 위 init 두 명령을 실행하고 다시 시작한다. ALTER TYPE은 테이블 재작성과 잠금을
동반할 수 있어 마이그레이션 트랜잭션에만 유한한 10분 statement timeout을 적용한다. commit/rollback 후
일반 Worker의 15초 제한은 유지된다. 적용 이력은 document_schema에서 domain/version 1·2로 확인한다.
Outbox 문자열·ID·발행 상태는 바꾸거나 재발행하지 않는다. 향후 pgvector 색인은 별도 범위다.

DB 시작 시 SQLSTATE 없는 libpq 오류도 알려진 인증 거부·없는 DB/역할은 재시도하지 않는다.
네트워크 거부·timeout·서버 중단 및 분류되지 않은 OperationalError는 기존 유한 정책(최대 3회,
120초 창)으로 재시도한다. 원문 오류나 연결 자격 증명은 로그에 넣지 않는다.

## 기존 MySQL에서 복사

1. collector와 publisher를 모두 중지하고 종료를 확인한다. 시세 Worker는 중지하지 않는다.
2. 새 PostgreSQL 앱 DB와 접속 설정을 준비한다.
3. 다음 명령을 실행한다. backup-dir은 아직 없는 로컬 폴더여야 한다.
4. verified 보고서와 건수·내용 해시·pending·시퀀스 결과를 확인한 뒤 PostgreSQL Worker를 켠다.

~~~powershell
uv run python -m imhear_market_data.documents.migrate copy --source-env .env.news.local --target-env .env.documents.local --backup-dir D:/private-backups/documents-before-pg --report var/documents-copy.json
~~~

원천 10개 테이블에 READ 잠금을 잡고 gzip JSONL 백업을 완성한다. 이후 비어 있는 대상에 한 트랜잭션으로 COPY한다.
대상 테이블 잠금은 전체 내용 검증과 commit까지 유지한다. 백업과 원천은 삭제하지 않는다.
실패한 COPY의 업무 데이터는 전부 rollback되며 완성된 백업은 남는다. 비어 있지 않은 대상은 덮어쓰지 않는다.

- 비교: 테이블별 전체 PK 순서의 SHA256·건수·발행 상태, 다음 Outbox ID의 정확한 일치.
  다음 ID는 MAX(id)+1과 백업 nextIdentity 중 큰 값이어야 하며 앞서거나 뒤처진 시퀀스 모두 거부한다.
- JSON 메타데이터는 객체 기준으로 비교한다. Outbox 문자열은 재직렬화하지 않아 저장된 payload를 그대로 유지한다.
- MySQL DATETIME은 기존 계약의 UTC로 해석하고 TIMESTAMPTZ로 저장한다. 날짜만 있는 공시는 DATE를 유지한다.
- CHAR의 빈 문자열 패딩만 제거해 비교한다. 원래 없던 snapshot이나 종목을 새로 만들지 않는다.
- 기존 MySQL schema checksum은 다른 PostgreSQL DDL의 적용 이력으로 복사하지 않는다. PostgreSQL은 domain/version/checksum을 별도로 기록한다.

~~~powershell
# Worker가 정지한 상태에서 비교한다. 전환 후 새 데이터가 쌓인 DB는 과거 백업과 달라지는 것이 정상이다.
uv run python -m imhear_market_data.documents.migrate verify --target-env .env.documents.local --backup-dir D:/private-backups/documents-before-pg

# 새 빈 PostgreSQL 앱 DB에 백업을 복구한다. 대상은 target-env가 지정한다.
uv run python -m imhear_market_data.documents.migrate restore --target-env .env.documents-restore.local --backup-dir D:/private-backups/documents-before-pg
~~~

PostgreSQL에 새 쓰기를 시작하기 전에는 이전 MySQL Worker/image로 복귀할 수 있다.
전환 뒤에는 새 PostgreSQL 데이터부터 보존·이전해야 하므로 오래된 MySQL로 즉시 돌리지 않는다.
자동 양방향 동기화와 역이관은 제공하지 않는다. Kafka ACK와 DB 발행 표시 사이 장애의 같은 ID 재전달 가능성은 기존 at-least-once 계약과 같다.

## 조회 예시

~~~sql
SELECT receipt_no, title, stock_code, receipt_date, revision
FROM dart_disclosures ORDER BY receipt_date DESC, receipt_no DESC LIMIT 50;

SELECT document_id, payload->>'title' AS title, published_at, revision
FROM naver_news_documents ORDER BY published_at DESC LIMIT 50;

SELECT symbol, search_query, count(*)
FROM naver_news_symbols GROUP BY symbol, search_query ORDER BY count(*) DESC LIMIT 20;

SELECT count(*) AS pending FROM dart_outbox WHERE published_at IS NULL;
SELECT count(*) AS pending FROM naver_news_outbox WHERE published_at IS NULL;
~~~

공시 본문·첨부와 뉴스 기사 본문은 이번 이관에 추가하지 않는다. 검색 snippet과 기사 본문을 구분한다.
RAG·요약·pgvector·알림 Consumer는 후속이며 기존 Kafka topic과 소비 계약은 유지한다.

## 검사

CI는 MySQL·PostgreSQL 서비스를 띄워 기존 저장·새 저장·엔진 간 복사/복구를 검사한다.
로컬에서는 DOCUMENTS_PG_INTEGRATION=1, DOCUMENTS_COPY_INTEGRATION=1, DOCUMENTS_INTEGRATION=1과
각 전용 _test DB 접속값을 주입한 뒤 uv run pytest를 실행한다. 실제 업무 DB에서는 실행하지 않는다.

일반 uv run pytest는 외부 DB 검사를 건너뛰며 단위·CLI 검사를 실행한다.
성능 실행법과 한계는 [전후 측정 기록](documents-postgresql-performance.md)에 남긴다.

## 2026-12-14 뉴스 운영 변경 (#43)

위의 일회성 뉴스 실행 기록은 이관 당시 상태다. 이후 [100개 기업 10분 수집기](news-collector.md)를 추가했다.
news 스키마 v3는 일정 테이블만 추가하며 v1/v2 데이터와 Outbox 상태를 보존한다.
기존 공시 300초 수집과 별도로 실행한다.
