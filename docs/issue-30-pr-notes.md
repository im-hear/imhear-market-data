# PR 제목

[Refactor] 키움 REST·WebSocket 시장데이터 수집 경로 추가

base: `develop` / head: `refactor/#30-kiwoom-market-data`

## 관련 이슈 🛠

- Related #30 — DATA 범위 구현. 다른 저장소 연동은 후속.

## 작업 내용 📝

- 키움 REST 종목·현재가·분봉·일봉 조회와 WebSocket 체결 수집 추가
- KIS 이력을 유지하며 키움 dataset·출처·캐시·이벤트 분리
- 기존 저장·가공 Worker 연결, 실행 방법과 BE·FE·AGENT 후속 작업 문서화

## 스크린샷 📸

화면 변경 없음. 통합 테스트 결과와 실제 조회 후 DB 결과를 선택적으로 첨부.

## 미완료 작업 😅

- 실제 키움 모의 키·허용 IP를 통한 REST 및 장중 체결 수신 검증
- BE·FE·AGENT 소비 계약 변경 및 전체 서비스 연결

## 리뷰어에게 📢

- 기본 KIS 경로는 유지되며 `MARKET_PROVIDER=kiwoom`으로 선택합니다.
- 새 dataset/source를 소비자가 지원한 뒤 서비스의 active dataset을 전환해야 합니다.
- 기존 DB 스키마·KIS 데이터는 변경하지 않습니다. 설정으로 복귀 가능합니다.
- 팀원 Approve 후 develop에 Squash merge합니다.

### 검증 결과

| 항목 | 결과 |
| --- | --- |
| 전체 테스트·실제 MySQL/Redis/Kafka 통합 | 83 passed, 제외 없음 |
| REST 현재가·분봉 DB 저장 및 중복 저장 | 통과 · 합성 키움 응답 사용 |
| Ruff check / format | 통과 |
| wheel/sdist 패키징 | 통과 |
| Docker 이미지 빌드 | 통과 |
| 실제 키움 API 조회·장중 수신 | 미실행 |
