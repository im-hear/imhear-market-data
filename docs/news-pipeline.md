# 네이버 뉴스 파이프라인 · #36

현재 뉴스·공시 저장은 [PostgreSQL 실행·이관 안내](documents-postgresql.md)를 따른다. 아래 과거 적재 기록은 당시 환경의 결과다.

키움 시세와 DART 공시로부터 독립된 수집·저장·발행 Worker다. 최초 develop `f4a4193`에서 분기했으며, 2026-12-09 공시 PR #39가 병합된 develop `bbb6ee7`과 동기화했다. 뉴스 실행은 DART Worker의 기동에 의존하지 않는다.

```text
NAVER API HUB /search/v1/news (날짜순)
    → 응답·링크·시간 검증 / 제공 요약과 기사 본문 구분
    → PostgreSQL 기사·종목/검색어 연결·검색 원본·Outbox
    → 별도 Publisher → imhear.news.naver.v1
```

최근 7일 코스피 전체 기업의 일회성 백필 설정·조회 한도는 [주간 뉴스 수집 명세](news-kospi-week.md)를 참고한다.

## 자격 증명과 실행

2026-07-31부터 NAVER Developers의 검색 API 신규 등록은 중단됐다. **네이버 클라우드 → NAVER API HUB → Application → NAVER 검색 → 뉴스**를 신청해야 한다. 옛 `openapi.naver.com` 또는 `X-Naver-Client-*` 인증을 사용하지 않는다.

현재 호출 주소는 `https://naverapihub.apigw.ntruss.com/search/v1/news`, 인증 헤더는 `X-NCP-APIGW-API-KEY-ID`와 `X-NCP-APIGW-API-KEY`다. 키는 추적하지 않는 `.env.news.local`의 `NAVER_NEWS_CLIENT_ID`, `NAVER_NEWS_CLIENT_SECRET`으로 주입한다. `config/news.env.example`을 참고한다. 기존에 주입된 환경 변수가 dotenv보다 우선한다.

```powershell
uv sync --frozen
uv run --env-file .env.documents.local python -m imhear_market_data.news --env-file .env.news.local init
uv run --env-file .env.documents.local python -m imhear_market_data.news --env-file .env.news.local collect --targets config/news-targets.example.json --max-pages 1 --once
uv run --env-file .env.documents.local python -m imhear_market_data.news --env-file .env.news.local publish --create-topic --once
```

`--once`를 생략하면 수집은 기본 300초, 발행은 5초 간격으로 반복한다. `publish --once`는 최대 100개 미전달 이벤트 한 묶음을 처리한다. 뉴스 대상은 명시한 종목 코드와 검색어 목록이며 예시 파일에는 삼성전자·SK하이닉스가 있다. 검색어가 잘못 지정된 종목을 코드만으로 자동 보정하지 않는다.

수집 기본값은 앞선 48시간, 페이지당 100개·최대 10페이지, 하루 1,000회 요청 예산이다. `--lookback-hours`, `--max-pages`, `--daily-budget`, `--interval`로 조절한다. 하루 예산은 자격 증명의 ID 해시와 한국 날짜를 기준으로 PostgreSQL에서 원자적으로 예약하므로 재시작·동시 실행으로 초기화되지 않는다. 재시도도 호출 예산을 소비한다. 네트워크 전송 직전 중단되면 사용량을 보수적으로 더 셀 수 있다. 이 예산은 이 Worker들의 호출에만 적용되며 다른 서비스의 사용량은 공급자의 전체 한도와 별개로 확인해야 한다.

## 저장 계약

[뉴스 이벤트 필드·검색 근거·호환 계약](news-event-contract.md)을 소비자 구현 기준으로 사용한다.

| 테이블 | 내용 |
| --- | --- |
| `naver_news_documents` | 원문 URL 해시별 최신 제목·시각·출처 메타데이터와 버전 |
| `naver_news_symbols` | 기사 ↔ 종목·검색어의 다대다 연결 |
| `naver_news_search_snapshots` | 검색어별 제공 요약·강조 태그를 포함한 원본 응답 |
| `naver_news_outbox` | 버전·종목별 이벤트와 Kafka 전달 상태 |
| `naver_news_checkpoints` | 조회 창·완료 시각·검색 범위 제한 여부 |
| `naver_news_budget` | 앱 ID 해시·한국 날짜별 요청 예약 횟수 |

원문 링크가 있으면 그 문자열을 ID 생성에 사용하고 없으면 제공 링크를 사용한다. 추적 매개변수를 추측해 URL을 변조하지 않는다. 같은 기사가 여러 종목으로 검색되면 기사 본체는 하나이며 종목 연결과 원본 응답은 따로 보존한다. 원문 URL이 변경된 기사를 같은 기사라고 추측해 병합하지 않는다.

제목의 검색 강조 태그·HTML entity를 정규화해 텍스트 표시값을 만들고, script/style 내용은 읽기 텍스트에서 제외한다. 원본 응답은 별도로 보존하므로 렌더러는 원문 HTML을 그대로 실행해서는 안 된다. 검색어에 따라 달라지는 요약문과 강조 태그는 기사 수정의 근거로 사용하지 않는다. 제목·공개 시각·출처 URL 메타데이터가 바뀌면 새 버전으로 기록한다. 본문을 수집하지 않으므로 본문 자체의 정정을 감지한다고 주장하지 않는다.

`summaryType=provider-search-snippet`이며 `summary`는 네이버 제공 검색 패시지다. AI가 생성한 요약이나 기사 전체 본문이 아니다. `publishedAt`은 네이버 제공 시각을 UTC로 정규화한 값이며 `collectedAt`과 구분한다. 종목 연결은 `association=configured-search-query`로 표시하며 해당 기업과 기사의 확정적인 인과관계를 의미하지 않는다.

## 범위와 장애 처리

검색 결과는 고정 snapshot이 아니다. 매번 1페이지부터 겹치는 시간 범위를 다시 읽고 원문 ID·버전으로 재처리를 견딘다. 경계 시각과 같은 기사도 포함하며 반복 페이지·순서 이상·중간 페이지 실패를 완료로 처리하지 않는다. 최대 페이지까지 최근 결과가 남으면 `coverage=capped`로 기록하고 이전 완료 시각을 갱신하지 않는다. `available-results`도 해당 검색 응답 범위의 완료일 뿐 전체 언론사의 모든 뉴스 수집을 뜻하지 않는다. 오래 중단됐거나 검색 상한 너머인 구간은 자동 복구가 보장되지 않는다.

기사·종목 연결·검색 원본·Outbox는 페이지별 한 트랜잭션으로 저장한다. DB 실패 시 모두 취소되며 이미 저장된 앞 페이지는 재수집 시 중복 억제한다. Publisher끼리는 이름 있는 잠금으로 직렬화하며, Kafka 전송 대기 중에는 원천 저장을 막는 행·범위 잠금을 잡지 않는다. 실제 두 DB 연결로 전달 대기 중 새 원천 저장을 검증했다. 인증·HTTP 429·로컬 하루 예산 초과는 조용히 재시도하지 않고 명시 실패로 종료한다. timeout/5xx는 제한 재시도와 증가하는 대기 간격을 사용한다. 키·헤더·응답 본문·traceback은 로그에 출력하지 않으며 인증을 싣고 외부 redirect를 따라가지 않는다.

Kafka key는 종목 코드, 이벤트 ID는 `naver-news:{원문 URL 해시}:{버전}:{종목}`이다. 새 종목 연결에도 이벤트를 만들고 제목 등 메타데이터 변경 시 이미 연결된 종목 모두에 전달한다. 확인 응답 후 DB 완료 표시 전에 중단되면 같은 이벤트가 재전송될 수 있으므로 Consumer는 eventId 중복 제거와 문서 버전 비교를 해야 한다. 알림·색인 소비 그룹은 분리해야 하며 이번 작업에서 LLM·임베딩·알림 Consumer를 구현하지 않았다.

## Docker

```powershell
docker compose --env-file .env.news.local -f compose.pipeline.yaml -f compose.documents.yaml -f compose.news.yaml --profile news run --rm news-collector python -m imhear_market_data.news init
docker compose --env-file .env.news.local -f compose.pipeline.yaml -f compose.documents.yaml -f compose.news.yaml --profile news up --build -d news-collector news-publisher
```

기존 시세 서비스나 Docker 데이터 경로를 바꾸지 않는다. 뉴스 Worker만 `on-failure:3`으로 제한 재시작한다. 실행 예시의 대상 JSON 마운트를 실제 대상 파일로 교체할 수 있다.

## 이용 조건

2026-10-07 시행 NAVER API HUB 약관은 검색 결과의 가공·보관·AI 입력에 제한을 두고 있다. 이번 기술 구현이 데이터 사용 허락이나 개인 프로젝트의 약관 예외를 의미하지 않는다. 장기 보관·AI 연계의 사용 권한은 별도 확인 대상이며, 이번 코드에는 LLM 호출을 넣지 않았다. 현재 영속 저장 데이터와 Outbox를 자동 삭제하는 보존 기간 정책은 구현하지 않았다.

## 최신 develop 동기화·실제 적재 · 2026-12-09

공시 PR #39 병합 후 뉴스 브랜치를 develop `bbb6ee7`과 충돌 없이 병합했다. 기존 뉴스 client·worker·storage·CLI와 공통 실행/HTTP 재시도·Kafka·DB 연결 코드는 보류 전 `b4f864c`와 동일하다. 이번에는 런타임 로직을 추가하지 않고 통합 회귀와 실제 적재를 다시 검증했다.

삼성전자·SK하이닉스 각 최신 100개, 총 200개 검색 결과를 API 2회로 받아 신규 기사 160건을 저장했다. 검색어 사이에 같은 기사가 있으므로 검색 결과 수와 기사 수는 다르다.

| 저장 항목 | 이전 | 적재 후 |
| --- | ---: | ---: |
| 중복 제거 기사 | 144 | 304 |
| 기사·종목·검색어 연결 | 207 | 407 |
| 검색어별 스냅샷 | 200 | 400 |
| 버전·종목별 Outbox 이벤트 | 422 | 622 |
| 미전달 이벤트 | 0 | 0 |

- 동일한 실제 응답을 메모리에서 재처리한 결과 변경·새 이벤트가 모두 0건이었다. 재처리 검증에는 API를 추가 호출하지 않았다.
- 새 Outbox 이벤트 200건을 Kafka에 전달했고 재발행은 0건이었다. 이벤트 200건은 기사 200건을 의미하지 않는다.
- 이번 조회는 종목당 1페이지로 제한해 `coverage=capped`로 기록했다. 최근 48시간 전체 수집 완료를 주장하지 않는다.
- 전체 pytest **175 통과·33 건너뜀**, 뉴스 MySQL 테스트 **6 통과**, 공시 MySQL 테스트 **6 통과**, Ruff·wheel·Docker 이미지 `imhear-market-data:news-develop-sync` 빌드를 확인했다. 기본 pytest에는 기존 Starlette 경고 1건이 있다.
- wheel에 뉴스 초기·검색 스냅샷 마이그레이션과 DART SQL이 함께 포함되는지 확인했다. DB 테스트는 별도 `*_test`에서 실행했다.
- 상시 뉴스 수집은 시작하지 않았다. 기존 기사·공시를 삭제하지 않았으며 실제 원문·검색 결과를 저장소 증거 파일에 복사하지 않았다.

[호출 수·적재 전후·동일 응답 재처리·전달 기록](evidence/news-local-2026-12-09.json). 측정 시각은 파일의 UTC 기준이며 이후 조회 결과는 달라질 수 있다. 기존 성능 측정은 [성능 기록](news-performance.md), [실행부 비용](news-guidelines.md#전후-실행-비용)을 참고한다. 이번 동기화에서 뉴스 실행 경로의 소스는 동일하므로 추가적인 성능 개선을 주장하지 않는다.

### DataGrip 조회

```sql
SELECT COUNT(*) AS article_count
FROM market_data.naver_news_documents;

SELECT
    JSON_UNQUOTE(JSON_EXTRACT(payload, '$.title')) AS title,
    published_at AS published_at_utc,
    original_url,
    revision
FROM market_data.naver_news_documents
ORDER BY published_at DESC
LIMIT 30;
```

## 검증과 근거

모의 HTTP 단위 테스트와 별도 `*_test` MySQL에서 중복·여러 종목 연결·검색어별 요약 차이·메타데이터 수정·호출 예산·동시 예약·rollback·Kafka 전달 실패를 검사한다. 실제 API HUB 키로 두 종목 각 100개 결과를 조회하고 적재·발행했으며, 같은 실제 응답 재처리에서 변경/이벤트가 각각 0건인 것을 확인했다. 일회성 검증 후 무기한 상시 수집은 시작하지 않았다.

- [신규 신청 이관 공지](https://developers.naver.com/notice/article/32530)
- [API HUB Application 등록](https://guide.ncloud-docs.com/docs/apihub-application)
- [뉴스 API 요청·응답](https://api.ncloud-docs.com/docs/naver-api-hub-search-news)
- [현행 API HUB 이용약관](https://xv-ncloud.pstatic.net/images/provision/NAVER_API_%C3%AC%C2%84%C2%9C%C3%AB%C2%B9%C2%84%C3%AC%C2%8A%C2%A4_%C3%AC%C2%9D%C2%B4%C3%AC%C2%9A%C2%A9%C3%AC%C2%95%C2%BD%C3%AA%C2%B4%C2%80_APIHUB_261001_KR_clean_v2_1791769880751.pdf)

## 2026-12-14 수집기 추가 (#43)

과거의 두 종목 검증·코스피 7일 일회성 백필과 별도로, [100개 기업 10분 수집기](news-collector.md)를 추가했다.
Compose의 news-collector 기본 명령은 이제 watch600이다. 기존 collect 명령·이벤트·Publisher는 유지한다.
사용자별 관심/보유 알림은 아직 연결하지 않는다.
