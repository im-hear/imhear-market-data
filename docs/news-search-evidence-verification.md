# 뉴스 검색 근거 수정 검증 · 2026-12-10

대상: #36 / PR #40. 기준 커밋 cc251a8, 수정 커밋 fdbe07c.
실제 뉴스 수집·본문 처리·PostgreSQL 전환은 이번 검증에 포함하지 않는다.

## 재현과 수정

| 사례 | 수정 전·중 재현 | 최종 결과 |
| --- | --- | --- |
| 두 종목 연결 기사 수정 | 삼성전자 이벤트에 SK하이닉스 검색어·패시지 복제 | 각 종목의 저장 스냅샷 사용 |
| 같은 종목의 여러 검색어 | 단일 감지 검색으로 다른 검색 근거 대체 | searchMatches에 해당 종목의 모든 검색 근거 |
| 늦은 검색 응답·새 종목 연결 | 기사 공통 payload의 다른 검색어가 새 종목 이벤트로 복제 | 현재 기사 버전 + 새 종목의 실제 이전 스냅샷 |
| 기존 기사 payload | 이전에 저장한 단일 검색어를 새 연결의 근거로 오인 | 공통 정보만 추출, 불명확한 changeDetectedBy=null |
| 스냅샷 누락 | 다른 검색의 값으로 이벤트를 계속 생성 | 페이지 수정·연결·Outbox 롤백 |
| 배치 중 다른 연결의 종목 추가 | 이전 읽기 snapshot으로 새 연결 누락: 이벤트 2개, 기대 3개 | 기사 행 잠금 + 전용 READ COMMITTED 연결로 3개 |
| 진행 중 트랜잭션 전달 | 격리 설정이 현재 트랜잭션에 적용되지 않는 위험 | 연결 상태를 갱신해 시작 전 거부. 자동 commit/reconnect 없음 |

범위 공유 잠금을 넣는 중간 시도에서는 다른 기사의 종목 삽입을 막아 제한 시간 오류가 발생했다.
그 방식은 제거했다. 뉴스 세션의 읽기 수준만 바꾸며 서버·다른 Worker 기본값은 바꾸지 않는다.
PyMySQL은 SELECT 이후 연결의 상태 값이 갱신되지 않을 수 있어, reconnect=false ping으로 최신 상태를 확인한다.

## 최종 검사

| 명령·환경 | 결과 |
| --- | --- |
| 전체 pytest, Windows Python 3.13 | 181개 통과·외부 환경 의존 40개 제외 |
| DOCUMENTS_INTEGRATION=1, 전용 MySQL 테스트 DB | 뉴스 13개 통과, 제외 없음 |
| Ruff check / format check | 통과 |
| uv build | wheel·sdist 빌드 통과 |
| docker build -t imhear-market-data:news-contract-fix . | 통과 |
| staged diff 및 기존 로컬 키의 정확한 값 대조 | 비밀값 일치 0건 |

기본 suite의 제외 40개에는 실제 인프라가 필요한 뉴스 저장 검사 13개가 포함된다.
이 13개는 별도 실행으로 검증했다. 기존 Starlette/httpx 사용 중단 예정 경고 1건은 남아 있다.
두 순수 이벤트 조립 테스트는 일반 CI에서도 실행한다.

## 성능 영향·전후 비교

Windows·Docker MySQL 8.4, 전용 imhear_documents_test, 합성 100개 기사.
100건 저장/재생은 1회 워밍업 후 5회, 두 종목 수정도 1회 워밍업 후 5회다.
두 종목 연결은 각 한 검색어다. 실제 API·Kafka 네트워크·사용자 데이터는 사용하지 않았다.

| 측정 | 변경 전 p95 | 변경 후 p95 | 제안 예산 |
| --- | ---: | ---: | --- |
| 100건 신규 저장 | 941.04ms | 882.66ms | 2,000ms 이내 |
| 100건 동일 원천 재생 | 805.05ms | 909.14ms | 2,000ms 이내 |
| 두 종목 기사 100건 수정 | 981.44ms | 896.78ms | 3,000ms 이내 |
| 발행 콜백 중 다른 연결 저장 | 46.41ms | 14.11ms | 1,000ms 이내·5/5 성공 |
| 수정 시 삼성전자 이벤트의 잘못된 검색 근거 | 매 표본 100건 | 매 표본 0건 | 0건 |

재생 경로는 검색 근거 조회·조립이 추가돼 비용이 늘었다. 제안 예산은 충족했지만 성능 개선을 주장하지 않는다.
5회 nearest-rank p95는 최댓값이며 운영 SLA·실제 API 지연·고부하 처리량 근거가 아니다.

[원시 표본·환경·소스 해시](evidence/news-search-evidence-performance-2026-12-10.json)

재현은 각각 불변 소스 폴더를 사용한다. 기존 루트의 로컬 env에서 MySQL 설정만 읽고 반드시 전용 테스트 DB를 사용한다.

```powershell
python tools/benchmark_documents.py <소스폴더> news <커밋> <결과JSON>
python tools/benchmark_news_revisions.py <소스폴더> <커밋> <결과JSON>
```

## 적용·소비자 주의

[이벤트 계약](news-event-contract.md)과 [합성 JSON 예시](examples/news-revision-event.json)를 BE·Agent 소비 기준으로 사용한다.
새 소비자는 searchMatches를 우선하고 관측 contentHash·시각을 기사 공통 버전과 비교한다.
기존 토픽·schemaVersion·eventId는 유지하며 필드를 추가했다. 기존 소비자는 알 수 없는 추가 필드를 허용해야 한다.

기존 Outbox·이미 발행한 메시지·업무 DB 데이터는 수정하지 않았다.
과거 메시지에서 검색 근거가 잘못됐던 건의 정정·소비 결과 재구축은 별도 복구 작업이다.
이번에 대량 재수집·재발행하거나 알림을 다시 보내지 않았다.
