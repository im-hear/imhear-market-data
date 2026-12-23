# imhear-market-data

[뉴스·공시 RAG 전처리 및 청크 저장](docs/rag-chunks.md)
[정책브리핑 허용 원문 수집](docs/policy-news.md)

[로컬 BGE-M3 및 pgvector 색인 Worker](docs/rag-index.md)


## 뉴스·공시 PostgreSQL 이관 (#41)

뉴스·공시 메타데이터·검색 근거·Outbox·checkpoint·호출 예산은 PostgreSQL을 사용합니다.
시세·거래 MySQL은 유지합니다. [실행·DataGrip 연결·복사/복구](docs/documents-postgresql.md),
[설계 결정](docs/adr/2026-12-10-documents-postgresql.md)을 확인하세요.


## 공시 수집 (#35)

OpenDART 공시·회사코드 수집은 키움 시세와 별도 Worker로 실행합니다.
기본 수집 대상은 코스피 전체 공시 메타데이터이며, 수집 완료 후 5분 대기합니다. 필요할 때만 `--targets`로 기업을 제한합니다.
[DART 파이프라인 실행·원천/이벤트 계약·검증](docs/dart-pipeline.md)을 참고하세요.
API 키는 추적하지 않는 로컬 설정 또는 실행 환경으로 주입합니다.

ImHear 시장 데이터 서비스입니다. FastAPI 시작점과 KIS·키움 체결 수집, Kafka·MySQL 원천 저장 Worker를 포함합니다.
키움 전환은 [#30 실행·계약·후속 작업](docs/kiwoom-migration.md)을 확인하세요.
종목 상세용 최신가 이벤트는 [#33 BE 소비 계약·실행 방법](docs/quote-events.md)을 확인하세요.
명시적으로 키움을 선택하기 전에는 기존 KIS 경로를 유지합니다.
[수집·저장 실행 방법과 검증 범위](docs/ingestion-storage.md)를 확인하세요. 실제 KIS 장중 검증은 아직 남아 있습니다.

## 준비

- Python 3.13 (uv가 설치되지 않은 경우 `python -m pip install --user uv==0.13.10`)
- uv 0.13.10
- Docker Desktop (컨테이너 실행 시에만 필요)

`uv`가 PATH에 없으면 아래 명령의 `uv`를 `python -m uv`로 바꿉니다.
`.python-version`과 `uv.lock`을 함께 관리합니다.

Windows에서도 `Asia/Seoul` 시세 시각을 처리할 수 있도록 `tzdata`를 런타임 의존성으로 포함합니다.
아래 `uv sync --frozen`으로 함께 설치되며, 별도 수동 설치는 필요하지 않습니다.
[Python 시간대 데이터 안내](https://docs.python.org/3.13/library/zoneinfo.html#data-sources)를 참고하세요.

## 설치와 실행

```powershell
uv sync --frozen
uv run uvicorn imhear_market_data.main:app --reload --host 127.0.0.1 --port 8001
```

- 문서: http://127.0.0.1:8001/docs
- OpenAPI: http://127.0.0.1:8001/openapi.json
- 제품 경로는 아직 없으며 `/`는 404를 반환합니다.
- `.env.example`은 설정 예시입니다. uvicorn은 셸의 `UVICORN_*` 변수를 읽습니다.
  위 실행 명령의 명시적 포트/호스트가 우선하며, 로컬 `.env`를 자동으로 로드하지 않습니다.

## 검사와 패키징

```powershell
uv run ruff check .
uv run ruff format --check .
uv run pytest
uv build
```

기동 검사는 외부 연결 없이 OpenAPI가 제공되고 제품 경로가 비어 있는지 확인합니다.

## Docker

```powershell
docker compose up --build -d
docker compose down
```

호스트 포트는 8001이며 컨테이너는 일반 사용자로 실행합니다.
CI는 정적 검사·기동 검사·패키징·이미지 빌드를 수행합니다. 운영 배포는 구성하지 않습니다.

## KIS API 개발 도구

공식 API와 예제 코드를 검색하는 [KIS Code Assistant MCP 설치·설정](docs/kis-code-assistant.md)을 제공합니다.
개발 도구만 연결하며 실제 시세·계좌·주문 호출은 추가하지 않습니다.

## 협업

[Discord·Mattermost 개발 알림](docs/notifications.md)에서 알림 범위·Secrets 등록·활성화 순서를 확인합니다.

- [에이전트 작업 지침](AGENTS.md)
- [공통 개발 규칙](docs/engineering/team-rules.md)
- [저장소별 개발 기준](docs/engineering/development.md)
- [Codex·팀 코드 리뷰](docs/engineering/code-review.md)
- [보안 검토 정책](SECURITY.md)

[개발 지침](AGENTS.md)을 따릅니다. 초기 설정 작업은 [#1](https://github.com/im-hear/imhear-market-data/issues/1)에서 관리합니다.

## 초기 설정 검증 기록

2026-12-01 로컬 검증: Ruff 정적 검사·서식, pytest 1개, wheel/sdist 패키징, Docker 이미지 빌드와 OpenAPI HTTP 200 통과.
GitHub Actions는 설정만 추가했으며 원격 실행 결과는 아직 없습니다.

## 시장 데이터 가공 (#19)

[가공 실행·소비 계약](docs/market-data-processing.md)과
[임시 정책 및 PR 전달 사항](docs/issue-19-pr-notes.md)을 참고한다.

## 뉴스 수집 (#36)

뉴스 검색은 NAVER API HUB의 별도 Worker로 수집·저장·Kafka 발행합니다.
[뉴스 파이프라인 실행·호출 예산·원천/이벤트 계약·이용 조건](docs/news-pipeline.md)을 참고하세요.
API HUB에서 발급한 키를 추적하지 않는 로컬 설정 또는 실행 환경으로 주입합니다.

## 기업 뉴스 10분 수집 (#43)

[100개 기업 수집기 운영](docs/news-collector.md): 최근 2시간 겹침 조회, 기업별 일정·오류 재시도,
일일 요청 예산, PostgreSQL/Outbox 적재를 지원한다. 사용자별 알림은 후속 작업이다.

뉴스 수집 주기는 [시간대·KRX 휴장일 설정](docs/news-polling-policy.md)을 기본으로 사용한다.
AI 요약 응답 제공 여부와 검색 설명의 차이는 [확인 기록](docs/news-ai-summary-availability.md)을 참고한다.

## 직전 거래일 종가 자동 등록 (#50)

체결 수집기와 별도로 아래 프로세스를 실행합니다. 시세 DB 마이그레이션을 먼저 적용하고
실행 환경에 `MARKET_PROVIDER=kiwoom`, 수집기와 같은 `KIWOOM_ENV`(paper 또는 real),
키움 REST 인증 정보와 `MYSQL_*` 연결 정보를 주입합니다. DB 계정에는
`processing_reference` 조회와 신규 등록 권한이 필요합니다.
환경 파일을 사용할 때는 추적하지 않는 파일을 `--env-file`로 지정합니다.

```sh
uv run market-reference --at 08:30 --symbols 005930 000660 035420 005380 035720 373220
```

- 기본 시각은 한국 시간 08시 30분입니다. 이후 시작하면 당일분을 바로 처리합니다.
  `--at 08:30` 대신 `--once`를 쓰면 당일분만 즉시 실행하고 실패 종목이 있으면 1로 종료합니다.
- 주말과 XKRX 휴장일은 건너뜁니다. 임시 휴장일은 `--extra-closed-date YYYY-MM-DD`를
  반복해 지정합니다. 거래정지 등으로 직전 거래일 비수정 일봉이 없거나 거래량이 0이면
  이전 날짜의 종가로 대체하지 않습니다.
- 키움 일봉 요청은 종목별 순차 실행합니다. 일봉 누락과 DB 연결 오류는 2초, 4초 후
  재시도합니다. HTTP 일시 오류는 기존 REST 어댑터의 재시도 정책을 따릅니다.
  로그의 registered, retry, failed로 결과를 확인하고 실패 종목만 당일에 다시 실행할 수 있습니다.
- 동일 종가는 재등록해도 유지됩니다. 기존 값과 충돌하면 덮어쓰지 않습니다.
  등록 후 해당 거래일 체결이 있는 종목의 현재가에서 `previousCloseStatus=AVAILABLE`과
  전일 대비 금액·등락률을 확인합니다.

## 과거 분봉 복구 (#59)

마이그레이션 계정으로 `uv run market-backfill --init`을 한 번 실행한다. 체결 처리 테이블도
먼저 초기화한다. 키움 모의 키와 DB 접속 정보는 실행 환경에 주입한다.

```sh
MARKET_PROVIDER=kiwoom KIWOOM_ENV=paper uv run market-backfill --symbols 005930 000660
```

한국 시간 오늘에서 7일 전 자정까지 ka10080 비수정 1분봉을 종목별 순차 조회한다.
최대 20페이지, 2만 건 제한과 기존 REST 일시 오류 재시도를 적용한다. 응답이 더 이어지는데
한도에 도달하면 해당 종목의 저장을 중단한다. 임시 휴장일은 `--extra-closed-date YYYY-MM-DD`로
반복 지정한다. 완료된 분만 UTC로 변환하고 두 테이블에 없는 분을 market_rest_bars에 추가한다.
체결·현재가·기존 REST 행을 갱신하지 않는다. 동시 삽입 충돌은 롤백 후 한 번 재조회한다.
재실행으로 누락을 복구할 수 있지만 공급자가 주지 않은 분이나 부분 수집된 체결 봉은 보장하지 않는다.
first/last는 공급자 관측 범위다. 휴장과 공백을 구분하도록 이전 거래일을 REST 봉에 기록한다.

[EC2 문서 수집과 적재 검증](docs/ec2-documents.md)
