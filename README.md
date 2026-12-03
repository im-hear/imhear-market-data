# imhear-market-data

ImHear 시장 데이터 서비스입니다. FastAPI 시작점과 KIS 체결 수집·Kafka·MySQL
1분봉 Worker를 포함합니다. Worker는 CLI로 별도 실행합니다.
버전 1의 계약·실험 범위는 [파이프라인 문서](docs/pipeline-v1.md)를 참고합니다.

## 준비

- Python 3.13 (uv가 설치되지 않은 경우 `python -m pip install --user uv==0.13.10`)
- uv 0.13.10
- Docker Desktop (컨테이너 실행 시에만 필요)

`uv`가 PATH에 없으면 아래 명령의 `uv`를 `python -m uv`로 바꿉니다.
`.python-version`과 `uv.lock`을 함께 관리합니다.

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

## 파이프라인 v1 로컬 실행

macOS에서 `uv`가 PATH에 없다면 `export PATH="$HOME/.local/bin:$PATH"`를 먼저 실행합니다.
VS Code는 이 DATA 폴더를 열고 Python 인터프리터로 `.venv/bin/python`을 선택합니다.
Docker Desktop을 실행한 뒤 아래 명령을 사용합니다.

```bash
uv sync --frozen
docker compose -f compose.pipeline.yaml up -d
mkdir -p var
uv run market-data init --dataset replay-demo
uv run market-data fixture --count 1000 --output var/synthetic.jsonl
```

MySQL은 localhost:13306, Kafka는 localhost:19092입니다. 로컬 전용 비밀번호는 compose에 있습니다.
MySQL 준비가 끝난 뒤 init을 실행합니다. init은 스키마와 dataset별 토픽을 준비합니다.
fixture는 가짜 데이터임을 나타내는 replay dataset만 만들며 기존 파일을 덮어쓰지 않습니다.

터미널 하나에서 Consumer를 실행합니다.

```bash
uv run market-data consume --dataset replay-demo --group replay-demo-bars \
  --batch-size 1 --wait 0.1 --metrics var/baseline.jsonl
```

다른 터미널에서 재생합니다.

```bash
uv run market-data replay --dataset replay-demo --input var/synthetic.jsonl --rate 100
uv run market-data outbox --dataset replay-demo --once
```

`--rate`는 원천 체결/초입니다. `--reverse-window 10`은 10건씩 역순으로 전달하고
`--duplicate-every 5`는 매 5번째 이벤트를 한 번 더 보냅니다.
실험 간 비교는 새 replay dataset과 Consumer Group으로 실행합니다.
같은 dataset에서 같은 입력을 다시 보내면 중복 처리 검증이 됩니다.
Kafka 메시지의 원천 시각은 유지하며 재생 시점은 Kafka 기록 시각으로 측정합니다.

### 실제 KIS 수집

로컬 `.env`에 발급받은 환경의 `KIS_APP_KEY`와 `KIS_APP_SECRET`을 입력합니다.
`.env.example`을 복사할 때 기존 `.env`를 덮어쓰지 않습니다.

```bash
uv run market-data --env-file .env init --dataset live-paper
uv run market-data --env-file .env consume --dataset live-paper --group live-paper-bars \
  --batch-size 1 --metrics var/live-paper.jsonl
# 다른 터미널에서 실행
uv run market-data --env-file .env collect --environment paper --symbols 005930 \
  --capture var/kis-paper-frames.jsonl --max-trades 10
```

실전 키는 `--environment real`과 `live-real` dataset을 사용합니다.
수집은 기본 한 종목이며 구현의 구독 상한은 10개입니다. 실제 계정 제한은 별도로 확인합니다.
수집 원본 파일은 커질 수 있으므로 수집 세션별 파일을 지정하고 디스크 공간을 확인합니다.
인증·구독 응답은 캡처하지 않습니다. 실제 주문·계좌 API는 호출하지 않습니다.
공식 예제와 같은 `ws://` 시세 주소를 사용하며 TLS 보호된 WebSocket이라고 주장하지 않습니다.
네트워크 단절 구간은 로그에 남고 자동 백필은 제공하지 않습니다.
전송 실패 시 캡처 파일로 replay dataset에서 검증할 수 있습니다. 실시간 dataset 자동 복구는 후속 작업입니다.

### 장애·성능 검증

```bash
PIPELINE_INTEGRATION=1 uv run pytest
uv run python scripts/benchmark-pipeline.py --batch-size 1 --count 1000
uv run python scripts/benchmark-pipeline.py --batch-size 50 --count 1000
uv run python scripts/benchmark-pipeline.py --batch-size 100 --count 1000
```

통합 검증은 고유 replay dataset을 생성하며 실제 Kafka/MySQL을 사용합니다.
DB 커밋 전·후, offset 커밋 후, Outbox 발행 후 자식 프로세스를 종료하고 재시작 결과를 확인합니다.
`--failpoint`는 replay dataset에서만 허용하며 종료 코드는 86입니다.
성능 스크립트는 이미 Kafka에 적재한 합성 데이터를 처리하는 실험입니다.
Kafka→DB 지연에는 초기 backlog와 Consumer Group 배정 시간이 포함됩니다.
처리량은 첫 데이터를 받은 poll부터 마지막 offset 기록까지 측정합니다.
`maxRssPlatformUnits`는 macOS에서 byte, Linux에서 KiB입니다.
`var/`에는 로컬 원본·측정 결과를 보관하고 Git·Docker 빌드에서 제외합니다.

파싱 오류·ID 충돌·DB 오류는 Worker를 중단하고 offset을 진행하지 않습니다.
원인을 수정한 뒤 같은 Consumer Group으로 재실행합니다. 오류 입력을 자동으로 건너뛰지 않습니다.
배치 최대 1000건, poll 최대 5초, DB 호출 timeout 30초, Kafka 최대 poll 간격 300초입니다.
긴 트랜잭션 때문에 재할당되면 저장된 이벤트를 재처리하고 중복을 제거합니다.
실험 컨테이너 종료는 `docker compose -f compose.pipeline.yaml stop`을 사용합니다.
볼륨에는 실험 기록이 유지됩니다.

## 초기 설정 검증 기록

2026-12-01 로컬 검증: Ruff 정적 검사·서식, pytest 1개, wheel/sdist 패키징, Docker 이미지 빌드와 OpenAPI HTTP 200 통과.
GitHub Actions는 설정만 추가했으며 원격 실행 결과는 아직 없습니다.
