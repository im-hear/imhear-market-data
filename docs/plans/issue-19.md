# #19 구현 계획과 분기 기록

Goal: 원천 체결을 최신가·1분봉·버전 이벤트로 가공하고 DATA 소비 계약을 제공한다.
Architecture: #18 원천 저장 뒤 별도 group의 processing Consumer가 MySQL 집계/중복기록/Outbox를 확정한다.
Redis는 MySQL 최신가를 원자적으로 반영하고 실패 시 offset 확정을 보류한다. 재처리는 MySQL 최신가로 복구한다.
Spec: GitHub #19, 사용자 승인(지연 분봉 수정 허용, 감지 DATA 구현, 미정 정책 임시값 허용).

## 브랜치 전략

- 부모: feat/#18-kis-ingestion-storage
- 고정 분기점: 62743ff0d2144febe365dc085a98cd71bd25dffa
- 작업: feat/#19-market-data-processing
- #18 Squash merge 후 백업 브랜치를 남기고 #19 커밋만 최신 develop 위로 옮긴다.
- 이 분기점 이후에 #18 수정 커밋을 섞지 않고, 필요 시 출처를 기록한다.
- push/PR은 별도 사용자 승인 후 수행한다.

## 임시 정책 (사용자 구현 위임, 팀 확정 아님)

- latest quote 유효기간 30초. 미래 시각·30초 초과는 모의체결용 유효 시세로 표시하지 않는다.
- 봉은 무조건 provisional, coverage=unknown. 거래 없음/수집 공백을 추측하지 않고 빈 봉 생성 안 함.
- daily 3/5/10%: 최고 단계 1건, 종목/영업일/방향별 단계 상승만 재발행. 하락 후 재진입은 같은 단계 재발행 안 함.
- rolling5m 2%: 체결시각 5분 전 이하의 가장 최근 체결, 목표 기준시각과 60초 이내일 때만 사용.
- rolling5m 방향별 cooldown 300초. 지연·역순 체결은 봉 수정만 하고 과거 알림 신규 발행 안 함.
- 알림 실사용은 enable-provisional-alerts 명시 플래그로 활성화. 기본은 집계만.
- 전일 종가 참조는 영업일별 명시 입력. 거래일 캘린더 없이 전일을 추정하지 않는다.
- 과거 일봉과 실시간 분봉은 별도 출처·저장소로 유지, 분봉 중복 구간 자동 혼합 안 함.

## 작업 순서 / 검증

- [x] 1. MySQL 분봉·최신가·중복기록·Outbox: 지연/중복/충돌/분경계 통합 테스트
- [x] 2. Redis 원자 비교와 MySQL 복구: 역순 업데이트와 캐시 소실 통합 테스트
- [x] 3. 임시 감지 정책: 임계값·단계 상승·방향·지연 입력 단위/통합 테스트
- [x] 4. processing/outbox/recover/query CLI: DB/Redis 이후 offset, Outbox 발행 실패 재시도
- [x] 5. 조회 계약·과거 일봉 경계: 조회기간·결측·가격 단위·버전 정의
- [x] 6. 전체 테스트·빌드·최종 독립 리뷰, 개선 기록과 PR 전달 사항

Review focus: 같은 종목 동시 Consumer, Redis 손실 후 오래된 재처리, Outbox 전송 후 미확정,
모의체결 시세 freshness·테스트데이터 혼합, 지연체결 알림 재발행.
검증 데이터는 replay namespace만 사용하고 기존 .env/테이블/캡처를 변경하지 않는다.
BE 구현·실제 장중 통합은 별도 연결 작업으로 남긴다.

로컬 구현·검증 단계 완료. 과거 분봉 자동 연결, BE 통합, 실제 장중 검증은 PR 전달 문서의 미완료 항목으로 유지한다.
