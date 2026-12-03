"""Send metadata-only GitHub notifications. Event text is never executable code."""

import json
import os
import re
from http.client import HTTPException
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

BOT = "chatgpt-codex-connector[bot]"
BRANCHES = {"main", "develop"}


def positive_id(value):
    if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
        raise ValueError("invalid GitHub identifier")
    return value


def is_codex(user):
    return user.get("login") == BOT and user.get("type") == "Bot"


def review_state(body):
    match = re.search(r"<!-- codex-review-state:v1 (\{.*?\}) -->", body, re.DOTALL)
    if not match:
        return {}
    try:
        value = json.loads(match.group(1))
        return value if isinstance(value, dict) else {}
    except ValueError:
        return {}


def completed_reviews(event):
    current = review_state(event.get("comment", {}).get("body", ""))
    previous = review_state(event.get("changes", {}).get("body", {}).get("from", ""))
    completed = []
    for name, label in (("code_review", "코드"), ("security_review", "보안")):
        new, old = current.get(name), previous.get(name)
        if not isinstance(new, dict):
            continue
        commit = new.get("commit_sha", "")
        if (
            new.get("status") != "completed"
            or not isinstance(commit, str)
            or not re.fullmatch(r"[0-9a-fA-F]{40}|[0-9a-fA-F]{64}", commit)
        ):
            continue
        if (
            isinstance(old, dict)
            and old.get("status") == "completed"
            and old.get("commit_sha") == commit
        ):
            continue
        completed.append(label)
    return completed


def build_message(event_name, event, repository):
    if not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repository):
        raise ValueError("invalid repository")
    if event.get("repository", {}).get("full_name") != repository:
        raise ValueError("event repository mismatch")
    base = f"https://github.com/{repository}"
    if event_name == "workflow_dispatch":
        return f"[{repository}] 알림 연결 테스트\n{base}/actions"
    if event_name == "pull_request_target":
        pr = event.get("pull_request", {})
        if pr.get("base", {}).get("ref") not in BRANCHES:
            return None
        if event.get("action") == "opened":
            label = "PR 생성"
        elif event.get("action") == "closed" and pr.get("merged") is True:
            label = "PR 머지"
        else:
            return None
        number = positive_id(pr.get("number"))
        return f"[{repository}] {label} #{number}\n{base}/pull/{number}"
    if event_name == "workflow_run":
        run = event.get("workflow_run", {})
        if (
            event.get("action") != "completed"
            or run.get("name") not in {"CI", "Notification tests"}
            or run.get("conclusion") not in {"failure", "timed_out"}
        ):
            return None
        run_id = positive_id(run.get("id"))
        return f"[{repository}] CI 실패\n{base}/actions/runs/{run_id}"
    if event_name == "issue_comment":
        issue, comment = event.get("issue", {}), event.get("comment", {})
        if (
            event.get("action") not in {"created", "edited"}
            or "pull_request" not in issue
            or not is_codex(comment.get("user", {}))
        ):
            return None
        completed = completed_reviews(event)
        if not completed:
            return None
        number, item = positive_id(issue.get("number")), positive_id(comment.get("id"))
        return (
            f"[{repository}] Codex 리뷰 완료 #{number} ({'·'.join(completed)})\n"
            f"{base}/pull/{number}#issuecomment-{item}"
        )
    return None


def make_payload(platform, message):
    if platform == "discord":
        return {"content": message[:1900], "allowed_mentions": {"parse": []}}
    if platform == "mattermost":
        return {"text": message[:1900].replace("@", "＠")}
    raise ValueError("unsupported platform")


def webhook_url(platform, value):
    parts = urlsplit(value)
    if (
        parts.scheme != "https"
        or not parts.hostname
        or parts.username
        or parts.password
        or parts.fragment
        or parts.port not in {None, 443}
    ):
        raise ValueError("invalid webhook configuration")
    if platform == "discord":
        if parts.hostname not in {
            "discord.com",
            "ptb.discord.com",
            "canary.discord.com",
        } or not re.fullmatch(r"/api(?:/v[0-9]+)?/webhooks/[0-9]+/[A-Za-z0-9_.-]+", parts.path):
            raise ValueError("invalid Discord webhook configuration; use raw URL without /github")
        query = dict(parse_qsl(parts.query))
        if set(query) - {"thread_id", "wait"}:
            raise ValueError("unsupported Discord webhook query")
        if "thread_id" in query and not re.fullmatch(r"[0-9]+", query["thread_id"]):
            raise ValueError("invalid Discord thread")
        query["wait"] = "true"
        return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(query), ""))
    if (
        platform != "mattermost"
        or parts.query
        or not re.fullmatch(r"/hooks/[A-Za-z0-9_-]+", parts.path)
    ):
        raise ValueError("invalid Mattermost webhook configuration")
    return value


class NoRedirect(HTTPRedirectHandler):
    def http_error_302(self, req, fp, code, msg, headers):
        raise HTTPError("", code, "redirect rejected", {}, None)

    http_error_301 = http_error_303 = http_error_307 = http_error_308 = http_error_302


def send_notifications(message, urls, *, dry_run=False):
    failures = 0
    for platform in ("discord", "mattermost"):
        value = urls.get(platform)
        if not value:
            print(f"{platform}: skipped (secret not configured)")
            continue
        try:
            url = webhook_url(platform, value)
            if dry_run:
                print(f"{platform}: dry-run (no request)")
                continue
            body = json.dumps(make_payload(platform, message), ensure_ascii=False).encode("utf-8")
            request = Request(
                url,
                data=body,
                method="POST",
                headers={
                    "Content-Type": "application/json",
                    "User-Agent": "ImHear-GitHub-Notifications/1",
                },
            )
            with build_opener(NoRedirect()).open(request, timeout=15) as response:
                if not 200 <= response.status < 300:
                    raise ValueError("unexpected response status")
            print(f"{platform}: sent")
        except (HTTPError, URLError, HTTPException, OSError, ValueError):
            # Network exceptions may embed the URL/token or response body.
            print(f"{platform}: failed (check webhook configuration or platform availability)")
            failures += 1
    return failures


def main():
    try:
        event = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text(encoding="utf-8"))
        name = os.environ["GITHUB_EVENT_NAME"]
        message = build_message(name, event, os.environ["GITHUB_REPOSITORY"])
        if message is None:
            print("Skipped: event is not a configured notification")
            return 0
        urls = {
            "discord": os.getenv("DISCORD_WEBHOOK_URL"),
            "mattermost": os.getenv("MATTERMOST_WEBHOOK_URL"),
        }
        dry_run = (
            name == "workflow_dispatch"
            and str(event.get("inputs", {}).get("dry_run", "true")).lower() != "false"
        )
        if name == "workflow_dispatch" and not dry_run and not any(urls.values()):
            print("No webhook secrets configured; test not sent")
            return 1
        return int(send_notifications(message, urls, dry_run=dry_run) > 0)
    except (KeyError, ValueError, OSError):
        print("Notification failed: invalid event or configuration")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
