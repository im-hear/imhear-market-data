# 뉴스·공시 색인 Worker (#56)

[문서 전처리](rag-chunks.md)에서 준비한 두 종류의 문서를 공통 토픽으로 받는다. 기존 네이버 검색·알림 토픽은 소비하지 않는다. 로컬 Ollama의 [BGE-M3](https://ollama.com/library/bge-m3)를 사용한다. GPU 서버나 외부 모델 API로 원문을 보내지 않는다.

## 설치

별도 개발 환경에서 PostgreSQL 17용 [pgvector](https://github.com/pgvector/pgvector) 이미지와 Ollama를 띄운다. 기존 운영 DB 이미지를 그대로 교체하지 않는다. 기존 환경에서는 관리자와 백업 및 복구 계획을 확인한 뒤 동일한 PostgreSQL 버전의 확장을 설치한다. 아래 명령은 [문서 DB](documents-postgresql.md) 환경 파일과 Kafka가 준비된 경우에 사용한다.

~~~sh
docker compose -f compose.pipeline.yaml -f compose.documents.yaml -f compose.rag.yaml up -d postgres ollama
docker compose -f compose.pipeline.yaml -f compose.documents.yaml -f compose.rag.yaml exec ollama ollama pull bge-m3
~~~

관리자가 대상 DB에서 한 번 실행한다.

~~~sql
CREATE EXTENSION IF NOT EXISTS vector;
~~~

배포 계정으로 청크 → 벡터 순서로 스키마를 설치한다. 호스트에서 실행하며 포트는 RAG_OLLAMA_PORT(기본 11434), Kafka 주소는 KAFKA_BOOTSTRAP_SERVERS를 사용한다. 모델 digest가 embedding.py의 DIGEST와 다르면 중단한다. 모델 교체 시 버전과 차원을 검토하고 새 버전 backfill 후 검색 Client의 버전을 전환한다.

~~~sh
uv run --env-file .env.documents.local python -m imhear_market_data.rag init
uv run --env-file .env.documents.local python -m imhear_market_data.rag.worker init
uv run python -m imhear_market_data.rag.worker topic
~~~

## 실행 및 장애 복구

로컬 topic 명령은 3개 파티션, 복제 수 1로 생성한다. 운영은 인프라 정책에 맞게 사전 생성한다.
뉴스 파일 반입과 공시 원문 준비 후 publish는 주기적으로 호출한다. 한 번에 100건을 발행한다.
consume은 별도 프로세스로 실행하며 수집기·알림과 독립적으로 재시작한다.

~~~sh
uv run --env-file .env.documents.local python -m imhear_market_data.rag publish
uv run --env-file .env.documents.local python -m imhear_market_data.rag.worker consume
~~~

- imhear.rag.chunks.v1의 문서 키를 확인한 후 DB에서 최신 버전을 읽는다. 역순 메시지나 재발행도 최신 상태를 따른다.
- 모델 호출 중에는 DB 잠금을 유지하지 않는다. 16개씩 임베딩하고 rag_vector_stage에 완료 배치를 저장한다. 버전이 바뀌면 결과를 폐기한다. 새 문서 버전 또는 명시적 철회 시 이전 청크와 두 벡터 테이블의 해당 행이 함께 제거된다.
- 모든 청크가 준비되면 한 트랜잭션에서 rag_vectors를 교체한 뒤 Kafka offset을 동기 커밋한다. 처리 오류는 건너뛰지 않고 종료한다. 재시작 시 같은 이벤트에서 미완료 배치를 이어간다. 스키마 오류는 생산자와 이벤트를 확인한 후 재개한다.
- 모델 요청 timeout은 60초, Worker의 문서별 새 배치 시작 한도는 480초, Kafka max.poll.interval은 900초다. 대형 문서는 아래 backfill로 먼저 처리할 수 있다. backfill은 누락분, reindex는 완료 문서까지 다시 처리한다.

~~~sh
uv run --env-file .env.documents.local python -m imhear_market_data.rag.worker backfill
uv run --env-file .env.documents.local python -m imhear_market_data.rag.worker reindex
~~~

## 검색 연동

Agent 읽기 계정은 rag_search 뷰만 읽는다. 같은 모델 digest로 만든 1,024차원 질의를 사용하고 model_version, symbol, 기준 시점, 허용 출처를 제한한다. 코사인 거리 연산자는 `<=>`다. published_at이 NULL인 자료는 published_date 정밀도를 유지한다. collected_at과 prepared_at을 확인하고, 색인 당시의 상태를 재현하려면 indexed_at도 확인한다. 원문 변경 시 과거 버전은 검색되지 않는다.

## 검증

테스트 전용 DB(이름 끝이 _test)와 별도 브로커에서만 실행한다. live_rag는 시험 토픽을 사용하며 예제 뉴스로 실제 모델을 호출한다.

~~~sh
RAG_PG_TEST=1 uv run pytest -q tests/test_rag.py tests/test_rag_index.py
RAG_PG_TEST=1 RAG_LIVE=1 uv run pytest -qs tests/live_rag.py
~~~

로컬 Docker에서 PostgreSQL 17 + pgvector, Kafka 3.9.1, Ollama BGE-M3로 Wikinews 한국어 요약 1개를 색인했다. 같은 이벤트를 다시 처리한 결과 추가 색인은 0건이다. 예열 후 한 청크를 10회 순차 재색인한 p50은 4,086.46ms, 최대는 4,977.53ms였다. 한국어 질의와의 코사인 거리는 0.2619였다. 단일 문서 검색 경로 검증이며 순위 품질이나 운영 처리량은 평가하지 않았다.

## 주기 실행 (#70)

BGE-M3를 준비한 별도 실행 호스트에서 DB 색인 계정과 로컬 Ollama 포트를 주입한다.
공시 다운로드까지 수행할 때만 DART_API_KEY와 --dart를 사용한다.
기존 #63 HTML 파싱 수정도 반영한 뒤 실행한다.

```sh
uv run python -m imhear_market_data.rag.scheduler --dart --limit 10 --once
uv run python -m imhear_market_data.rag.scheduler --dart --limit 10 --interval 300
```

한 DB당 한 프로세스로 실행한다. 두 큐 각각 최대 10건을 처리한 뒤 300초 대기한다.
filings.changed는 저장 문서 수, vectors.changed는 반영 청크 수다. attempts, failures,
elapsedMs와 실패 ID를 확인한다. 실패 문서는 다음 순회에서 다시 시도한다.
단발 실행은 부분 실패 시 1로 종료한다. DB나 모델 연결 실패 시 감독 프로세스에서
재시작한다. 장기 실패 ID는 원본 형식과 사용량 한도를 확인한다.
