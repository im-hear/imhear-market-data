import contextlib
import http.client
import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.error import HTTPError, URLError

import notify

REPO = "im-hear/imhear-frontend"
DISCORD = "https://discord.com/api/webhooks/123/test-token"
MATTERMOST = "https://meeting.example.org/hooks/test-token"


def payload(**fields):
    return {"repository": {"full_name": REPO}, **fields}


def pr(action="opened", **fields):
    return payload(
        action=action,
        number=7,
        pull_request={
            "number": 7,
            "merged": False,
            "base": {"ref": "develop"},
            "title": "@everyone $(touch /tmp/injection)",
            **fields,
        },
    )


def summary(status="completed", commit="a" * 40, security=None):
    state = {"code_review": {"status": status, "commit_sha": commit}}
    if security:
        state["security_review"] = {"status": security, "commit_sha": commit}
    return "<!-- codex-review-state:v1 " + json.dumps(state) + " -->"


class EventTests(unittest.TestCase):
    def test_pr_open_and_merge_but_not_close_or_unrelated_branch(self):
        message = notify.build_message("pull_request_target", pr(), REPO)
        self.assertIn("PR 생성 #7", message)
        self.assertIn("https://github.com/im-hear/imhear-frontend/pull/7", message)
        self.assertNotIn("touch", message)
        self.assertNotIn("@everyone", message)
        self.assertIn(
            "PR 머지 #7",
            notify.build_message("pull_request_target", pr("closed", merged=True), REPO),
        )
        self.assertIsNone(notify.build_message("pull_request_target", pr("closed"), REPO))
        self.assertIsNone(
            notify.build_message("pull_request_target", pr(base={"ref": "experimental"}), REPO)
        )

    def test_only_failed_or_timed_out_ci_not_notification_workflow(self):
        event = payload(
            action="completed",
            workflow_run={
                "id": 42,
                "name": "CI",
                "conclusion": "failure",
                "run_attempt": 2,
            },
        )
        message = notify.build_message("workflow_run", event, REPO)
        self.assertIn("CI 실패", message)
        self.assertIn("/actions/runs/42", message)
        for result in ("success", "cancelled", "skipped"):
            event["workflow_run"]["conclusion"] = result
            self.assertIsNone(notify.build_message("workflow_run", event, REPO))
        event["workflow_run"]["conclusion"] = "timed_out"
        self.assertIsNotNone(notify.build_message("workflow_run", event, REPO))
        event["workflow_run"]["name"] = "Team notifications"
        self.assertIsNone(notify.build_message("workflow_run", event, REPO))

    def test_codex_summary_completion_ignores_progress_receipts_and_user_spoofing(self):
        event = payload(
            action="created",
            issue={"number": 7, "pull_request": {}},
            comment={
                "id": 91,
                "body": summary(),
                "user": {"login": "chatgpt-codex-connector[bot]", "type": "Bot"},
            },
        )
        self.assertIn("Codex 리뷰 완료 #7", notify.build_message("issue_comment", event, REPO))
        event["comment"]["body"] = summary("in_progress")
        self.assertIsNone(notify.build_message("issue_comment", event, REPO))
        event["comment"]["body"] = summary()
        event["comment"]["user"]["login"] = "someone"
        self.assertIsNone(notify.build_message("issue_comment", event, REPO))
        event["comment"]["user"]["login"] = "chatgpt-codex-connector[bot]"
        event["comment"]["body"] = "<!-- codex-review-receipt:v1 -->\nCodex Review: done"
        self.assertIsNone(notify.build_message("issue_comment", event, REPO))

    def test_summary_edit_notifies_new_completion_but_not_unchanged_completed_commit(self):
        event = payload(
            action="edited",
            issue={"number": 7, "pull_request": {}},
            comment={
                "id": 91,
                "body": summary(),
                "user": {"login": "chatgpt-codex-connector[bot]", "type": "Bot"},
            },
            changes={"body": {"from": summary("in_progress")}},
        )
        self.assertIn("#issuecomment-91", notify.build_message("issue_comment", event, REPO))
        event["changes"]["body"]["from"] = summary()
        self.assertIsNone(notify.build_message("issue_comment", event, REPO))
        event["comment"]["body"] = summary(commit="b" * 40)
        self.assertIsNotNone(notify.build_message("issue_comment", event, REPO))
        event["comment"]["body"] = summary(security="completed")
        message = notify.build_message("issue_comment", event, REPO)
        self.assertIn("보안", message)
        self.assertNotIn("(코드", message)

    def test_malformed_or_unknown_codex_summary_does_not_claim_completion(self):
        for body in [
            "<!-- codex-review-state:v1 {invalid} -->",
            summary(commit=None),
            '<!-- codex-review-state:v1 {"code_review": []} -->',
        ]:
            event = payload(
                action="created",
                issue={"number": 7, "pull_request": {}},
                comment={
                    "id": 91,
                    "body": body,
                    "user": {"login": "chatgpt-codex-connector[bot]", "type": "Bot"},
                },
            )
            self.assertIsNone(notify.build_message("issue_comment", event, REPO))

    def test_rejects_cross_repository_event_and_non_numeric_ids(self):
        event = pr()
        event["repository"]["full_name"] = "other/repository"
        with self.assertRaises(ValueError):
            notify.build_message("pull_request_target", event, REPO)
        event = pr(number="https://evil.example")
        with self.assertRaises(ValueError):
            notify.build_message("pull_request_target", event, REPO)

    @patch("notify.build_opener")
    def test_manual_test_defaults_to_dry_run_at_entrypoint(self, factory):
        with tempfile.TemporaryDirectory() as directory:
            event_path = Path(directory) / "event.json"
            event_path.write_text(json.dumps(payload(inputs={})), encoding="utf-8")
            with patch.dict(
                os.environ,
                {
                    "GITHUB_EVENT_PATH": str(event_path),
                    "GITHUB_EVENT_NAME": "workflow_dispatch",
                    "GITHUB_REPOSITORY": REPO,
                    "DISCORD_WEBHOOK_URL": DISCORD,
                    "MATTERMOST_WEBHOOK_URL": MATTERMOST,
                },
            ):
                self.assertEqual(notify.main(), 0)
        factory.assert_not_called()

    @patch("notify.build_opener")
    def test_manual_live_test_without_secrets_fails_instead_of_claiming_delivery(self, factory):
        with tempfile.TemporaryDirectory() as directory:
            event_path = Path(directory) / "event.json"
            event_path.write_text(
                json.dumps(payload(inputs={"dry_run": "false"})), encoding="utf-8"
            )
            with patch.dict(
                os.environ,
                {
                    "GITHUB_EVENT_PATH": str(event_path),
                    "GITHUB_EVENT_NAME": "workflow_dispatch",
                    "GITHUB_REPOSITORY": REPO,
                    "DISCORD_WEBHOOK_URL": "",
                    "MATTERMOST_WEBHOOK_URL": "",
                },
            ):
                self.assertEqual(notify.main(), 1)
        factory.assert_not_called()


class DeliveryTests(unittest.TestCase):
    def test_platform_payloads_block_mentions(self):
        discord = notify.make_payload("discord", "@everyone @here <@123>")
        self.assertEqual(discord["allowed_mentions"], {"parse": []})
        self.assertNotIn("@", notify.make_payload("mattermost", "@all @channel @user")["text"])

    def test_rejects_plain_http_wrong_host_and_github_compatibility_suffix(self):
        for platform, url in [
            ("discord", "http://discord.com/api/webhooks/123/token"),
            ("discord", "https://evil.example/api/webhooks/123/token"),
            ("discord", DISCORD + "/github"),
            ("mattermost", "http://meeting.example.org/hooks/token"),
            ("mattermost", "https://user:password@meeting.example.org/hooks/token"),
        ]:
            with self.assertRaises(ValueError):
                notify.webhook_url(platform, url)

    @patch("notify.build_opener")
    def test_dry_run_and_missing_secrets_never_make_requests(self, factory):
        self.assertEqual(notify.send_notifications("test", {"discord": DISCORD}, dry_run=True), 0)
        self.assertEqual(notify.send_notifications("test", {}), 0)
        factory.assert_not_called()

    @patch("notify.build_opener")
    def test_sends_both_payloads_as_json_and_waits_for_discord_confirmation(self, factory):
        response = Mock()
        response.__enter__ = Mock(return_value=response)
        response.__exit__ = Mock(return_value=False)
        response.status = 200
        factory.return_value.open.return_value = response
        self.assertEqual(
            notify.send_notifications("테스트", {"discord": DISCORD, "mattermost": MATTERMOST}),
            0,
        )
        calls = factory.return_value.open.call_args_list
        self.assertEqual(len(calls), 2)
        request = calls[0].args[0]
        self.assertIn("wait=true", request.full_url)
        self.assertEqual(json.loads(request.data)["content"], "테스트")
        self.assertEqual(json.loads(calls[1].args[0].data)["text"], "테스트")

    @patch("notify.build_opener")
    def test_failure_of_one_platform_does_not_skip_the_other_or_leak_secrets(self, factory):
        response = Mock()
        response.__enter__ = Mock(return_value=response)
        response.__exit__ = Mock(return_value=False)
        response.status = 200
        for error in (URLError(DISCORD), http.client.BadStatusLine(DISCORD)):
            with self.subTest(error=type(error).__name__):
                factory.return_value.open.reset_mock()
                factory.return_value.open.side_effect = [error, response]
                output = io.StringIO()
                with contextlib.redirect_stdout(output):
                    failures = notify.send_notifications(
                        "test", {"discord": DISCORD, "mattermost": MATTERMOST}
                    )
                self.assertEqual(failures, 1)
                self.assertEqual(factory.return_value.open.call_count, 2)
                self.assertNotIn("test-token", output.getvalue())
                self.assertNotIn(DISCORD, output.getvalue())

    def test_redirect_is_rejected_without_forwarding_webhook_payload(self):
        with self.assertRaises(HTTPError):
            notify.NoRedirect().http_error_302(None, None, 302, "Found", {})


if __name__ == "__main__":
    unittest.main()
