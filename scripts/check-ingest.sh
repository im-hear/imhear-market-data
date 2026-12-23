#!/bin/sh
# Check the same environment and DB path as each worker without calling a provider.
set -eu
cd "$(dirname "$0")/.."
ingest() {
    docker compose --env-file .env.ingest -f compose.ingest.yaml run --rm --no-deps -T "$@"
}
ingest filings sh -ec 'test -n "$DART_API_KEY" || { echo "Missing DART_API_KEY" >&2; exit 1; }'
ingest headlines sh -ec '
    test -n "$NAVER_NEWS_CLIENT_ID" && test -n "$NAVER_NEWS_CLIENT_SECRET" ||
        { echo "Missing Naver search credentials" >&2; exit 1; }
    python -m imhear_market_data.documents.verify --preflight'
