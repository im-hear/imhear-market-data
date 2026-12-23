# 검색용 문서 준비 (#54)

[문서 PostgreSQL](documents-postgresql.md)의 연결 환경을 사용한다. 원천 DB와 같은 DB에 별도 테이블을 만든다.
RAG 전용 계정에는 공시 테이블 읽기와 RAG 테이블 쓰기만 허용하고 스키마 설치는 별도로 수행한다.
공시 메타데이터 수집이 끝난 뒤 실행한다. 기존 수집기와 알림은 이 작업을 기다리지 않는다.

~~~sh
uv run --env-file .env.documents.local python -m imhear_market_data.rag init
uv run --env-file .env.documents.local python -m imhear_market_data.rag news config/rag.example.jsonl
uv run --env-file .env.documents.local --env-file .env.dart.local python -m imhear_market_data.rag dart --limit 10
~~~

- 뉴스는 운영자가 사용 범위와 출처를 확인한 Wikinews 텍스트를 한 줄에 한 건씩 가져온다. 실시간 수집은 포함하지 않는다. 네이버 API 검색 결과의 제목·요약·검색 원본은 읽지 않는다. 사용자 제출 파일은 받지 않는다.
- 예제는 [Wikinews 기여자, Samsung releases its first tablet computer](https://en.wikinews.org/wiki/Samsung_releases_its_first_tablet_computer) 기사 일부의 한국어 요약이다. [CC BY 2.5](https://creativecommons.org/licenses/by/2.5/)에 따라 원문 링크와 출처, 변경 사실을 함께 표시한다. 이미지와 제3자 자료는 제외한다. 실제 입력도 출처별 라이선스와 외부 전달 조건을 검토한다.
- [OpenDART 공시서류 원본](https://opendart.fss.or.kr/guide/detail.do?apiGrpCd=DS001&apiId=2019003)은 DART_API_KEY가 필요하다. 접수번호와 같은 이름의 .xml 파일에서 BODY만 읽는다. HTML로 제공된 거래소 공시는 HTML 본문만 추출하고 스크립트, 스타일, 바이너리 및 템플릿은 제외한다. 첨부물은 제외한다. 압축 8MB, XML 16MB, 정제 후 200만 자까지다. 실패하면 해당 문서를 저장하지 않고 종료하며 재실행하면 미처리 문서부터 재개한다.
- published_at이 없으면 published_date만 보존한다. collected_at은 원천 수집 시각, prepared_at은 본문 준비 시각이다. 과거 시점 검색은 세 시각과 날짜 정밀도를 모두 고려해야 한다.
- 청크는 NFC 정제 본문 기준 최대 800자, 겹침 없이 줄바꿈·공백을 우선한다. start_pos 포함, end_pos 제외다. 변경된 원문은 revision을 높이고 분할 방식 변경 시 CHUNK_VERSION을 높인다.
- 같은 버전의 내용 충돌은 중단한다. 새 버전은 청크를 교체하며 삭제는 해당 버전의 재수집을 막는다. 특정 버전 철회 예시는 아래와 같다.

~~~sh
uv run --env-file .env.documents.local python -m imhear_market_data.rag withdraw wikinews:samsung-tablet-20100906 1
~~~

문서·청크·발행 대기열은 함께 커밋한다. Kafka에 imhear.rag.chunks.v1 토픽을 구성한 뒤 KAFKA_BOOTSTRAP_SERVERS를 설정하고 아래 명령을 반복 실행한다. 한 번에 최대 100건을 발행한다. 키는 documentId이며 값은 schemaVersion, documentId, version, chunkVersion만 담는다. 중복 발행될 수 있어 소비자는 최신 DB 상태를 다시 확인한다.

~~~sh
uv run --env-file .env.documents.local python -m imhear_market_data.rag publish
uv run python tools/benchmark_chunks.py
uv run pytest -q tests/test_rag.py
~~~

격리된 *_test DB에서만 RAG_PG_TEST=1로 DB 테스트를 활성화한다. 합성 18,400자 문서 500회(10회 예열) 정제·분할 결과는 22개 청크, p50/p95 0.460/0.753ms였다. DB와 외부 요청은 제외했다.
