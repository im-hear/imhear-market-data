# EC2 뉴스·공시 수집

INFRA #17의 roles 실행 후 기존 imhear-dev_data 네트워크와 postgres DNS를 확인한다.
config/ingest.env.example을 DATA 루트의 .env.ingest(600)에 복사한 뒤 DOCUMENT_COLLECTOR_PASSWORD, DART_API_KEY,
NAVER_NEWS_CLIENT_ID, NAVER_NEWS_CLIENT_SECRET을 설정한다. 네이버 검색 API용 자격을 확인한다.
소유자 DOCUMENT_PG_PASSWORD는 schema 실행 시에만 INFRA 환경에서 주입한다.

~~~sh
ingest() { docker compose --env-file .env.ingest -f compose.ingest.yaml "$@"; }
ingest --profile setup --profile check build
ingest run --rm schema
# INFRA에서 sh scripts/document-db.sh grants 및 check 실행
sh scripts/check-ingest.sh
ingest run --rm filings python -m imhear_market_data.dart sync-corporations
ingest run --rm filings python -m imhear_market_data.dart collect --once
ingest run --rm headlines python -m imhear_market_data.news watch --once
ingest run --rm verify
ingest up -d filings headlines
~~~

check-ingest는 외부 호출 없이 키 설정 여부와 수집 계정의 DB 연결 및 권한을 검사한다.
키의 유효성은 각 공급자의 첫 수집 결과로 확인한다.
장외 등 수집할 자료가 없는 경우 verify는 실패한다. 수집 시각·건수와 고유 ID 수를 비교한다.
호출 한도와 메모리를 확인한 뒤 정기 수집을 시작한다. 기존 수집기와 중복 실행하지 않는다.
정지 시 ingest stop을 사용한다. Outbox 발행은 기존 별도 Publisher에서 관리한다.

## 승인 문서 색인 및 검증 (#63)

별도 Worker 호스트에 [BGE-M3](rag-index.md)를 준비한다. EC2 DB는 외부에 열지 않고
동일 사설망 또는 SSH 터널로 연결한다. .env.index에 DOCUMENT_PG_* (document_indexer),
RAG_OLLAMA_PORT, DART_API_KEY를 설정한다. Ollama는 Worker의 loopback에 둔다.

~~~sh
uv run --env-file .env.index python -m imhear_market_data.rag.batch --news config/rag.example.jsonl --symbol 005930 --query '삼성전자 태블릿'
uv run --env-file .env.index python -m imhear_market_data.rag.batch --dart-limit 10 --symbol 005930 --query '삼성전자 실적'
~~~

첫 명령은 격리 DB에만 사용한다. 운영 뉴스 파일은 검토한 Wikinews JSONL만 허용한다.
네이버 검색 결과를 본문으로 변환하지 않는다. 두 번째 명령은 최신 공시부터 전처리하고
누락된 전체 청크를 색인한다. 검증은 종목별 최근접 문서 ID와 거리만 출력하며,
원하는 공시의 접수번호와 비교한다. 주기 실행은 이전 배치 종료 후 예약한다.
뉴스 또는 공시 한 종류만 적재하면 검색 검증도 해당 출처로 제한한다.
두 종류를 함께 적재하거나 기존 색인을 점검할 때는 --verify-source opendart 또는
--verify-source wikinews를 지정한다. 이 검사는 지정 종목의 현재 버전 검색 가능 여부를
확인하며 새 문서가 적재됐는지는 출력된 ID와 수집 이력으로 따로 확인한다.
기존 Kafka 소비자와 동일한 중복 방지 로직을 사용한다.

## 수집 전 로컬 검증

INFRA #17의 document-check.sql을 포함한 저장소를 ../INFRA에 두고
sh scripts/test-ingest-local.sh를 실행한다. 다른 위치는 INFRA_DIR로 지정한다.
별도 Docker 프로젝트와 임시 DB, 가짜 키로 권한 적용 전후와 키 누락을 검사한다.
네이버와 DART에 요청하지 않으며 실제 API 인증이나 수집 성공을 검증하지 않는다.
