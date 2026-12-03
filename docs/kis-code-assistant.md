# KIS Code Assistant MCP 개발 도구

한국투자증권 공식 API 명세와 예제 코드를 검색하는 개발 도구입니다.
시세 수신·금융 API 호출·계좌 조회·주문 실행은 구현하지 않습니다.
Trading MCP는 설치하지 않으며 KIS 앱키·시크릿·계좌번호를 이 도구에 전달하지 않습니다.

## 설치와 Codex 연결

Node.js 18 이상, Python 3.12 이상, uv, Codex CLI가 필요합니다.
앱의 Python 3.13 환경과 MCP의 Python 환경은 별도로 관리합니다.

저장소 루트에서 PowerShell로 실행합니다.

```powershell
./scripts/setup-kis-code-assistant.ps1
# uv가 PATH에 없으면 실행 파일을 지정합니다.
./scripts/setup-kis-code-assistant.ps1 -UvPath 'C:/path/to/uv.exe'
```

- npm 패키지는 `@koreainvestment/kis-code-assistant-mcp@0.1.1`로 고정합니다.
- `tools/kis-code-assistant/package-lock.json`과 공식 패키지에 포함된 `uv.lock`으로 설치합니다.
- 설치물과 MCP 가상환경은 `tools/kis-code-assistant/node_modules` 아래에 두며 Git에서 제외합니다.
- `codex mcp add`로 사용자 설정에 `kis-code-assistant`를 등록합니다. 다른 MCP 설정은 유지합니다.
- 같은 이름의 설정이 이미 있다면 이 저장소의 실행 경로로 갱신됩니다.
- 다른 위치로 저장소를 옮기거나 다시 클론하면 설치 스크립트를 다시 실행합니다.
- Codex를 다시 열어 도구를 불러옵니다. 현재 채팅에 도구가 즉시 추가된다고 가정하지 않습니다.

## 확인

```powershell
codex mcp get kis-code-assistant
$mcpPython = './tools/kis-code-assistant/node_modules/@koreainvestment/kis-code-assistant-mcp/.venv/Scripts/python.exe'
& $mcpPython ./scripts/check-kis-code-assistant.py --uv-path 'C:/path/to/uv.exe'
```

검사는 stdio MCP 초기화, 도구 목록, `inquire_price` API의 **문서 검색**만 실행합니다.
‘현재가 조회 API를 찾아줘’, ‘WebSocket 인증 예제를 찾아줘’와 같이 개발에 사용합니다.
검색 결과가 있다고 실제 API 권한·데이터 정확성·제품 연동이 검증된 것은 아닙니다.

연결을 해제하려면 `codex mcp remove kis-code-assistant`를 실행합니다.

## 작업과 검증

- 이슈: [#6](https://github.com/im-hear/imhear-market-data/issues/6)
- 작업 브랜치: `feat/#6-kis-code-assistant-mcp`
- 실제 시세 수집·Kafka·DB·주문 기능과 앱 실행 경로는 변경하지 않습니다.
- 설정에는 API 키를 넣지 않으며 기존 `.env`를 읽거나 변경하지 않습니다.

2026-12-03 로컬 검증:

- 설치 스크립트 실행과 Codex 사용자 설정 등록 성공. 기존 `node_repl` MCP 설정 유지 확인
- 공식 패키지 0.1.1 설치, npm audit 지적 0건, 공식 Python 잠금 파일 설치 성공
- stdio 초기화·9개 도구 목록·현재가 API 문서 검색 통과. 실제 시세·계좌·주문 호출 없음
- Ruff 정적 검사·서식 검사, 기존 앱 기동 테스트 1개 통과
- Codex 재실행 후 현재 채팅에 도구가 노출되고, MCP로 현재가 API 문서 검색 결과 2건을 받는 것까지 확인

## 공식 자료

- [KIS Code Assistant MCP](https://github.com/koreainvestment/open-trading-api/blob/main/MCP/KIS%20Code%20Assistant%20MCP/README.md)
- [Codex MCP 설정](https://developers.openai.com/codex/mcp)
