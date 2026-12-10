# 네이버 뉴스 이벤트 계약 · v1 검색 근거 보완

관련 이슈: #36 / PR #40. 공급자는 DATA, 소비자는 향후 BE 뉴스·알림 및 Agent 색인 Worker다.
토픽 `imhear.news.naver.v1`, `schemaVersion=1`, 종목 Kafka key 및 기존 eventId 생성 규칙을 유지한다.
새 필드는 추가 항목이며 기존 소비자는 알 수 없는 필드를 허용해야 한다.

## 기사 공통 정보와 검색 근거

| 필드 | 의미·형식 |
| --- | --- |
| documentId | `naver-news:{원문 URL SHA-256}` |
| version | 원문 제목·공개 시각·출처 URL 메타데이터의 증가 버전. 검색 설명 변경만으로 증가하지 않음 |
| contentHash | 현재 기사 버전의 공통 메타데이터 해시 |
| title / originalUrl / providerUrl / publishedAt | 현재 확정한 기사 버전의 정규화된 정보 |
| collectedAt | 그 기사 버전을 수락한 관측 시각. UTC 오프셋 포함. 마지막 검색 시각·이벤트 발행 시각이 아님 |
| symbol | 이 이벤트의 종목 코드. Kafka key와 같음 |
| association | `configured-search-query`. 기업 관련성·인과관계를 확정했다는 의미가 아님 |
| searchMatches | 이 symbol에 연결된 검색어들의 이벤트 생성 당시 최신 저장 스냅샷 배열 |
| changeDetectedBy | 기사 버전을 수락한 검색의 `{symbol, searchQuery, collectedAt}`. 기존 레코드에서 알 수 없으면 null |

각 searchMatches 항목은 아래와 같다.

| 필드 | 의미 |
| --- | --- |
| searchQuery | 해당 종목을 기사와 연결한 검색어 |
| summary / summaryType | 해당 검색의 제공 패시지 / `provider-search-snippet`. 자체 AI 요약이 아님 |
| collectedAt | 그 검색 결과를 수집한 원천 관측 시각 |
| contentHash | 그 검색 스냅샷에서 관측한 기사 공통 메타데이터 해시 |

검색 근거는 query_hash 오름차순으로 배열화한다. 감지 검색과 연결 검색을 서로 대체하지 않는다.
다른 종목 검색에서 기사 수정이 발견돼도 이전 종목의 검색 요약은 새로 생성하지 않는다.
searchMatches 항목의 contentHash가 기사 contentHash와 다르면 해당 요약은 다른 기사 버전 관측에 속한다.
내용 해시의 문자열 크기로 최신성을 비교하지 않는다.

## v1 단일 필드 호환

`searchQuery`, `summary`, `summaryType`, `raw`는 이 이벤트 symbol의 대표 검색 스냅샷을 가리킨다.
수집 시각이 가장 최신인 검색을 고르고, 동률이면 query_hash가 가장 큰 항목을 사용한다.
`searchSnapshotCollectedAt`은 이 대표 스냅샷의 관측 시각이다.

raw는 대표 검색의 원문이므로 raw.title과 공통 title이 다를 수 있다. 표시 제목·기사 버전은 공통 필드를,
검색 근거는 searchMatches를 사용한다. top-level searchQuery는 수정 감지 검색어를 뜻하지 않는다.
새 소비자는 단일 호환 필드보다 searchMatches를 우선한다.

[삼성전자 이벤트 예시](examples/news-revision-event.json)는 SK하이닉스 검색에서 기사 버전 2를 감지했지만,
삼성전자 이벤트에는 삼성전자 검색 설명만 포함한 합성 예시다.

## 저장·정합성

- 기사 payload의 신규 저장은 공통 메타데이터와 changeDetectedBy만 보존한다.
  검색어·패시지·raw는 종목/검색어별 스냅샷 테이블에서 읽는다.
  기존 기사 payload는 이벤트 조립 시 공통 필드만 추출해 호환하고, 감지 정보는 추정하지 않는다.
- 기사 행 FOR UPDATE를 얻은 뒤에 검색 근거를 조회한다. 같은 기사의 쓰기와 버전은 이 행 잠금으로 직렬화한다.
- NewsStore는 진행 중 트랜잭션이 없는 전용 연결을 받아 그 세션만 READ COMMITTED로 설정한다.
  한 페이지의 앞선 기사 조회 이후 다른 연결이 커밋한 종목 연결도 뒤 기사에서 볼 수 있다.
  MySQL 서버 기본값·시세/DART의 다른 연결은 바꾸지 않는다. 다른 도메인의 연결을 공유하지 않는다.
- 검색 근거 조회에 범위 공유 잠금을 추가하지 않는다. 다른 기사의 종목 삽입을 막지 않도록 한다.
- 연결된 검색 스냅샷이 없으면 다른 검색의 값을 대입하지 않고 페이지 저장·수정·Outbox를 모두 롤백한다.
- 늦은 검색 결과로 새 종목이 연결돼도 현재 기사 버전은 유지하고 그 종목의 실제 관측 근거를 조합한다.
- 기사·연결·검색 스냅샷·이벤트는 기존처럼 한 페이지 트랜잭션으로 확정한다. 실패 페이지의 checkpoint는 전진하지 않는다.

## 멱등성·기존 이벤트

eventId는 `naver-news:{원문 URL 해시}:{기사 버전}:{종목}`이다.
새 종목 연결과 공통 기사 수정에 이벤트를 생성한다. 같은 원천의 재실행은 새 이벤트가 없다.
검색 설명만 갱신되거나 같은 종목에 검색어가 추가돼도 이미 생성한 동일 버전·종목 이벤트는 재작성하지 않는다.
따라서 searchMatches는 발행 이벤트 생성 시점의 근거이며 이후 검색 변경을 지속 전송하는 피드는 아니다.

이미 저장·발행한 v1 Outbox/Kafka 메시지는 이번 수정으로 바꾸거나 자동 재발행하지 않는다.
새 필드가 없는 과거 이벤트의 단일 searchQuery/summary를 종목 연결의 확정 근거로 사용하지 않는다.
과거 소비 결과의 재구축이 필요하면 저장된 스냅샷을 사용하는 별도 복구 절차로 수행한다.
그때 새 근거를 과거 기사 버전의 관측처럼 붙이거나 같은 eventId에 다른 내용을 재발행하지 않는다.

소비자는 eventId 중복 제거와 documentId·symbol별 증가 version 비교를 수행한다.
알림 소비와 색인 소비는 별도 그룹으로 유지한다.

## MySQL 동작 근거

[READ COMMITTED의 문장별 읽기](https://dev.mysql.com/doc/refman/8.4/en/innodb-transaction-isolation-levels.html)와
[세션별 격리 수준](https://dev.mysql.com/doc/refman/8.4/en/set-transaction.html)을 따른다.

## 검증 기록

[회귀·동시성·성능 전후 검증](news-search-evidence-verification.md).
