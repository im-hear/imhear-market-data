# PR 제목

[Refactor] 키움 REST·WebSocket 시장데이터 수집 경로 추가

base: `develop` / head: `refactor/#30-kiwoom-market-data`

## 관련 이슈 🛠

- Related #30 — DATA 범위 구현. 다른 저장소 연동은 후속.

## 작업 내용 📝

- 키움 REST 종목·현재가·분봉·일봉 조회와 WebSocket 체결 수집 추가
- KIS 이력을 유지하며 키움 dataset·출처·캐시·이벤트 분리
- 일봉 전용 테이블·JSON 가져오기 추가, 중복·역순 입력 및 정정 갱신 처리
- 기존 저장·가공 Worker 연결, 실행 방법과 BE·FE·AGENT 후속 작업 문서화

## 스크린샷 📸

화면 변경 없음. 통합 테스트 결과와 실제 조회 후 DB 결과를 선택적으로 첨부.

## 미완료 작업 😅

- 실제 키움 모의 키·허용 IP를 통한 REST 및 장중 체결 수신 검증
- BE·FE·AGENT 소비 계약 변경 및 전체 서비스 연결

## 리뷰어에게 📢

- 기본 KIS 경로는 유지되며 `MARKET_PROVIDER=kiwoom`으로 선택합니다.
- 새 dataset/source를 소비자가 지원한 뒤 서비스의 active dataset을 전환해야 합니다.
- 기존 KIS 테이블·데이터는 유지하고 일봉 테이블만 추가합니다.
- 팀원 Approve 후 develop에 Squash merge합니다.

### 검증 결과

| 항목 | 결과 |
| --- | --- |
| 전체 테스트·실제 MySQL/Redis/Kafka 통합 | 92 passed, 제외 없음 |
| REST 현재가·분봉 DB 저장 및 중복 저장 | 통과 · 합성 키움 응답 사용 |
| Ruff check / format | 통과 |
| wheel/sdist 패키징 | 통과 |
| Docker 이미지 빌드 | 일봉 추가 전 통과 · 이번 변경은 패키징 검증 |
| 실제 일봉 결과 적재 | 사용자 조회 JSON 5건 저장 확인 · API 재호출 없음 |
| 실제 장중 WebSocket 수신 | 미검증 |
