# 뉴스 시간대별 수집 주기 · PR #44

기준 시간대는 Asia/Seoul이다. 고정10분 수집을 기본 설정 파일 기반 정책으로 변경했다.

| 구분 | 한국 시간 | 기본 주기 |
| --- | --- | --- |
| 거래일 야간·새벽 | 00:00~08:00 | 60분 |
| 거래일 장 전·장중 | 08:00~16:00 | 10분 |
| 거래일 장 마감 후 | 16:00~19:00 | 15분 |
| 거래일 야간 | 19:00~24:00 | 60분 |
| 주말·KRX 휴장일 | 종일 | 60분 |

정책 구간은 수집 빈도를 정하는 기준이며 실제 장 개장·폐장 상태를 판정하는 API가 아니다.
뉴스는 휴장일에도 수집한다. 08/16/19시 경계와 자정에서 다음 구간의 시작 슬롯을 존중한다.
처리가 길어 놓친 슬롯은 몰아서 실행하지 않는다.

## 설정과 달력

기본 파일은 `src/imhear_market_data/news/polling.json`이며 wheel에도 포함한다.
tradingDayBands의 start/intervalSeconds/name과 closedDayIntervalSeconds가 주기를 정한다.
추가 임시 휴장은 extraClosedDates, 특별 개장은 extraOpenDates에 ISO날짜 문자열로 입력한다.
동일 날짜를 두 목록에 동시에 넣거나 잘못된 시간·주기·정렬을 지정하면 API 호출 전 설정 오류로 종료한다.

`holidays==0.110`의 XKRX 달력을 사용한다. 공휴일·대체휴일·선거일뿐 아니라
근로자의 날과 연말 거래소 휴장을 포함한다. 2026년 평일17개 휴장과
2027년 연말 휴장을 테스트로 확인했다.
[달력 문서](https://holidays.readthedocs.io/en/latest/auto_gen_docs/korea_exchange/),
[KRX 휴장일 안내](https://open.krx.co.kr/contents/MKD/01/0110/01100305/MKD01100305.jsp),
[2026년6월3일·7월17일 거래소 휴장 발표](https://docs.publicnow.com/viewDoc?filename=37151%5CEXT%5CC324C1207E64FD91B987648534FF8545ABCD902C_BF3AB79ADDE83CEC7F9E6943AC7D9D2E9DBFEFDE.PDF).

달력은 로컬 규칙과 설정값으로 계산하며 매번 KRX에 접속하지 않는다.
향후 새로 발표되는 임시 휴장까지 자동 수신한다고 주장하지 않는다.
거래소 공지 확인 후 날짜 override를 갱신하거나 검토한 달력 버전으로 업데이트해야 한다.
이 계산은 뉴스 수집 빈도에만 사용하며 주문 승인·거래 가능 여부에 사용하지 않는다.

## 실행

```powershell
# 기본 시간대 설정
uv run --env-file .env.documents.local python -m imhear_market_data.news --env-file .env.news.local watch

# 별도 설정 파일
uv run --env-file .env.documents.local python -m imhear_market_data.news --env-file .env.news.local watch --schedule ./config/news-polling.json

# 명시적 고정 주기 override (시간대·휴장일 정책을 적용하지 않음)
uv run --env-file .env.documents.local python -m imhear_market_data.news --env-file .env.news.local watch --interval 600
```

Compose는 기본 JSON을 /app/news-polling.json에 읽기 전용 마운트한다.
NEWS_POLLING_CONFIG를 호스트의 다른 JSON 파일 경로로 설정할 수 있다.
파일은 시작 시 읽고 검증하므로 편집 후 news-collector만 재시작한다.
정책 파일의 값만 바꿀 때는 이미지를 다시 빌드할 필요가 없다.
제공자·DB 키가 없는 파일이며 기존 비밀 env_file 주입 경계는 그대로다.

## 재시작·오류

- 저장된 완료 대상은 현재 정책의 다음 슬롯으로 재계산한다. 더 짧은 구간으로 바뀌어 이미 기한을 넘겼으면 한 번만 즉시 처리한다.
- failures가 남은 재시도, next_run_at=NULL 영구 정지, 불확실한 진행 중30분 보류는 변경하지 않는다.
- 앱 전체 cooldown/blocked 상태는 그대로 유지한다.
- 짧은 오류 재시도60/120/240초는 유지하며, 빠른 재시도를 소진한 뒤에는 해당 시간대의 기본 주기를 사용한다.
- 최근2시간 겹침, 최대10페이지, 한국 날짜별2만회 예산과 미복구 gap 기록은 유지한다.
- 연결 감지 heartbeat는 계속 동작하므로 야간 DB I/O가 완전히0이 되는 정책은 아니다.

기업당1페이지·재시도없음의 이론값은 평일100×(8×6+3×4+13)=7,300회,
주말·휴장일100×24=2,400회다. 기존24시간10분의14,400회보다 약49.3%/83.3% 적다.
추가 페이지와 재시도 때문에 실제 요청량은 더 클 수 있으며 일일 예산을 넘겨 호출하지 않는다.
실제 DB I/O 감소율을 이 계산만으로 입증했다고 표시하지 않는다.

## 검증

경계 시각·UTC/KST·연도 변경·주말·근로자의 날·선거일·제헌절·연말휴장·override,
잘못된 설정·기본 CLI·재시작 재계산·오류/진행 중 보류 보존을 검사한다.
외부 API 호출 없이 순수 정책10000개 계산과 PostgreSQL100대상 일정 재계산을 측정한다.
합성 성능 예산은 각각p95 250ms/2초다. 도구는 tools/benchmark_news_polling.py다.

AI 요약은 [제공 여부 확인](news-ai-summary-availability.md)을 참고한다.
현재 API의 검색 설명은 이미 저장되지만 별도 AI 요약 데이터는 제공되지 않는다.

## 완료 시각과 스키마 v5

새 이미지 실행 전 기존 news init 명령으로 v5를 적용한다. v1~v4 SQL은 변경하지 않는다.
last_completed_at은 상한 도달·gap 결과를 포함한 실제 마지막 처리 완료 시각이다.
수집 범위의 last_window_end, 완전한 수집의 last_succeeded_at과 구분한다.
재시작 재계산은 실제 완료 시각을 기준으로 하므로, 긴 작업이 시간대 경계를 넘겼어도 이미 건너뛴 슬롯을 재실행하지 않는다.

명확한 기존 완료 레코드는 last_succeeded_at을 보존해 마이그레이션한다.
완료 여부를 증명할 수 없는 기존 capped/gap 레코드는 기존 기한을 유지하고,
새 버전에서 한 번 처리가 완료된 뒤 새 정책으로 재계산한다.
진행 중30분 보류를 완료 상태로 추측해 조기 실행하지 않는다.
