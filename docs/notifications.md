# GitHub 개발 알림

Discord와 Mattermost의 Incoming Webhook으로 같은 알림을 보낸다.
네 저장소의 알림 코드·workflow·테스트는 같은 내용을 유지한다.

## 보내는 알림

| 이벤트           | 알림 조건                                                                                     |
| ---------------- | --------------------------------------------------------------------------------------------- |
| PR 생성          | main/develop 대상 PR을 열었을 때                                                              |
| PR 머지          | main/develop 대상 PR이 실제 머지됐을 때. 머지 없이 닫으면 알리지 않음                         |
| CI 실패          | CI 또는 Notification tests가 failure/timed_out으로 끝났을 때                                  |
| Codex 리뷰 완료  | 공식 chatgpt-codex-connector 봇의 요약 댓글에서 코드/보안 리뷰 상태가 completed로 바뀌었을 때 |
| 수동 연결 테스트 | Actions에서 Team notifications를 직접 실행                                                    |

저장소 이름·이벤트·PR/CI 번호와 GitHub 링크만 보낸다. PR 제목/본문·리뷰 본문·로그·금융 데이터는 보내지 않는다.
Codex 요약 댓글의 생성·수정만 확인한다. 진행 중 상태·일반 사용자 댓글·개별 줄 댓글·별도 최종 인사 댓글은 보내지 않는다.
같은 리뷰 종류·커밋이 이미 completed였다면 추가 알림을 보내지 않는다.
2026-12-03 실제 댓글의 codex-review-state:v1 메타데이터를 기준으로 하며,
봇 계정이나 이 형식이 바뀌면 필터를 확인한다. 상세 결과는 GitHub 링크에서 확인한다.
Secrets가 제한되는 fork PR의 pull_request_review 대신 기본 브랜치에서 실행되는 issue_comment를 사용한다.

## Webhook과 Secrets

1. Discord: 서버/채널 설정 → 연동 → Webhook에서 알림 채널용 Webhook을 만든다.
2. Mattermost: 메뉴 → 통합 → Incoming Webhooks → 추가에서 채널을 지정한다.
   메뉴가 없다면 서버 관리자가 Incoming Webhooks를 허용했는지 확인한다.
3. 각 GitHub 저장소 Settings → Secrets and variables → Actions에 아래 Repository secrets를 등록한다.

| Secret                 | 값                                                   |
| ---------------------- | ---------------------------------------------------- |
| DISCORD_WEBHOOK_URL    | Discord에서 복사한 원래 Webhook URL. PTB 주소도 지원 |
| MATTERMOST_WEBHOOK_URL | Mattermost의 HTTPS Incoming Webhook URL              |

이 workflow는 직접 JSON을 전송한다. Discord URL 끝에 `/github`를 붙이지 않는다.
한 채널로 네 저장소를 모으려면 같은 Webhook 값을 각 저장소에 등록한다.
Secret이 없는 플랫폼은 건너뛰며 로그에 skipped가 남는다. 연결 성공과 구분한다.
URL은 문서·이슈·코드·로그에 적지 않는다. 폐기/변경 시 플랫폼에서 Webhook을 바꾸고 네 저장소 Secret을 갱신한다.

## 반영 순서

1. 작업 PR을 develop에 반영하고 CI와 Notification tests를 확인한다.
2. 팀 릴리스 방식에 따라 develop → main PR로 올린다. **기본 브랜치 main에 알림 workflow와 script가 모두 있어야 한다.**
3. Actions → Team notifications → Run workflow에서 main을 선택한다.
4. 처음에는 dry_run을 켜서 URL 설정만 검사한다. 실제 전송이나 Secret 값 출력은 하지 않는다.
5. dry_run을 끄고 다시 실행해 두 채널의 테스트 메시지를 확인한다.
6. 이후 실제 PR·CI 실패·Codex 최종 리뷰 알림이 도착하는지 확인한다.

issue_comment·workflow_run 등은 기본 브랜치의 workflow로 실행된다.
develop에만 머지한 상태, Secret만 등록한 상태, 테스트 메시지만 보낸 상태는 자동 알림 활성화 완료가 아니다.
알림 workflow는 항상 기본 브랜치의 script만 실행한다. PR head나 실패 CI의 산출물/캐시를 실행하지 않는다.

## 실패·중복 처리

- 플랫폼별로 독립 전송한다. Discord 실패가 Mattermost 시도를 막지 않으며 반대도 같다.
- 각 HTTP 요청 timeout은 15초다. 리다이렉트는 따라가지 않고 실패 처리한다.
- 실패 시 workflow를 실패로 표시하며 URL·인증 값·응답 본문은 출력하지 않는다.
- 자동 재전송은 하지 않는다. timeout 뒤 실제 도착 여부가 불명확하므로 채널을 확인한 후 재실행한다.
  재실행한 알림은 중복될 수 있다. 이 기능은 exactly-once 전달을 보장하지 않는다.
- Codex 요약에서 새 커밋 또는 새 리뷰가 완료로 전환되면 다시 알린다. 같은 completed 상태의 본문 수정은 알리지 않는다.
- 알림 workflow 자체의 실패는 다시 채널 알림을 만들지 않는다. Actions에서 확인한다.
- Discord는 allowed_mentions를 비우고 Mattermost는 @를 전각 문자로 바꿔 원치 않는 호출을 막는다.
- Discord 네이티브 GitHub Webhook이나 Mattermost GitHub 플러그인 구독도 같은 이벤트를 보내고 있다면 중복될 수 있다.
  사용할 전송 경로를 하나로 정한다.

## 로컬 검증

```powershell
python -m unittest discover -s .github/scripts -p test_notify.py -v
```

표준 라이브러리만 사용한다. 테스트는 실제 Webhook에 연결하지 않는다.
이벤트 분류, 다른 저장소/일반 사용자 위장 거부, JSON 전송, 멘션 억제, dry-run,
부분 실패, URL/리다이렉트 거부와 비밀 로그 방지를 검사한다.

## 참고

- [GitHub Actions 이벤트와 기본 브랜치 제약](https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows)
- [Discord Webhook API](https://docs.discord.com/developers/resources/webhook)
- [Mattermost Incoming Webhooks](https://docs.mattermost.com/integrations-guide/incoming-webhooks)
