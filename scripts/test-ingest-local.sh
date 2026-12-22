#!/bin/sh
# Local smoke test. Copy only tracked configuration and use disposable credentials.
set -eu
cd "$(dirname "$0")/.."
infra=${INFRA_DIR:-../INFRA}
tmp=$(mktemp -d)
export COMPOSE_PROJECT_NAME="ingest-test-$$"
export POSTGRES_PASSWORD=test DOCUMENT_PG_PASSWORD=test DOCUMENT_COLLECTOR_PASSWORD=test1
export DOCUMENT_INDEXER_PASSWORD=test2 DOCUMENT_READER_PASSWORD=test3
export DART_API_KEY=fixture NAVER_NEWS_CLIENT_ID=fixture NAVER_NEWS_CLIENT_SECRET=fixture
mkdir "$tmp/scripts"
cp scripts/check-ingest.sh "$tmp/scripts/"
cp -R "$infra/postgres" "$infra/sql" "$tmp/"
image=$(awk '/image: pgvector\// {print $2}' "$infra/compose.documents.yaml")
test -n "$image"
docker build -t "$COMPOSE_PROJECT_NAME" .
sed -e "s|build: \\.|image: $COMPOSE_PROJECT_NAME|" \
    -e 's/{external: true, name: imhear-dev_data}/{internal: true}/' \
    -e 's/outbound: {}/outbound: {internal: true}/' compose.ingest.yaml > "$tmp/compose.ingest.yaml"
cd "$tmp"
touch .env.ingest
cat > pg.yaml <<EOF2
services:
  postgres:
    image: $image
    environment:
      POSTGRES_USER: imhear_admin
      POSTGRES_DB: postgres
      POSTGRES_PASSWORD: test
      DOCUMENT_PG_PASSWORD: test
    volumes: ["./postgres:/docker-entrypoint-initdb.d:ro"]
    networks: [data]
    healthcheck:
      test: ["CMD", "pg_isready", "-h", "127.0.0.1", "-U", "imhear_admin", "-d", "imhear_documents"]
      interval: 1s
      retries: 30
EOF2
dc() { docker compose -f compose.ingest.yaml -f pg.yaml "$@"; }
trap 'dc down -v; docker image rm "$COMPOSE_PROJECT_NAME"' EXIT
dc up -d --wait postgres
psql_test() { dc exec -T -e DOCUMENT_COLLECTOR_PASSWORD -e DOCUMENT_INDEXER_PASSWORD -e DOCUMENT_READER_PASSWORD postgres psql -X -U imhear_admin -d imhear_documents; }
psql_test < sql/document-roles.sql
dc run --rm -T schema
if sh scripts/check-ingest.sh; then echo 'Unexpected access before grants' >&2; exit 1; fi
psql_test < sql/document-grants.sql
psql_test < sql/document-check.sql
sh scripts/check-ingest.sh
if DART_API_KEY='' sh scripts/check-ingest.sh; then echo 'Missing key accepted' >&2; exit 1; fi
echo 'Ingest preflight passed'
