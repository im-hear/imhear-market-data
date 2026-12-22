# EC2 뉴스·공시 수집

INFRA #17의 roles 실행 후 기존 imhear-dev_data 네트워크와 postgres DNS를 확인한다.
DATA 루트의 .env.ingest(600)에 DOCUMENT_COLLECTOR_PASSWORD, DART_API_KEY,
NAVER_NEWS_CLIENT_ID, NAVER_NEWS_CLIENT_SECRET을 설정한다. 네이버 검색 API용 자격을 확인한다.
소유자 DOCUMENT_PG_PASSWORD는 schema 실행 시에만 INFRA 환경에서 주입한다.

~~~sh
ingest() { docker compose --env-file .env.ingest -f compose.ingest.yaml "$@"; }
ingest --profile setup --profile check build
ingest run --rm schema
# INFRA에서 sh scripts/document-db.sh grants 실행
ingest run --rm filings python -m imhear_market_data.dart sync-corporations
ingest run --rm filings python -m imhear_market_data.dart collect --once
ingest run --rm headlines python -m imhear_market_data.news watch --once
ingest run --rm verify
ingest up -d filings headlines
~~~

장외 등 수집할 자료가 없는 경우 verify는 실패한다. 수집 시각·건수와 고유 ID 수를 비교한다.
호출 한도와 메모리를 확인한 뒤 정기 수집을 시작한다. 기존 수집기와 중복 실행하지 않는다.
정지 시 ingest stop을 사용한다. Outbox 발행은 기존 별도 Publisher에서 관리한다.
