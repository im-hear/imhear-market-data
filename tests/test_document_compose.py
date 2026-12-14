"""Render Compose with synthetic files only; never expose local configuration."""

import json
import os
import shutil
import subprocess

import pytest


@pytest.mark.skipif(shutil.which("docker") is None, reason="Docker Compose required")
def test_document_workers_receive_only_their_required_credentials(tmp_path):
    app = tmp_path / "app.env"
    app.write_text(
        "DOCUMENT_PG_USER=synthetic-app\nDOCUMENT_PG_PASSWORD=synthetic-db\n", encoding="utf-8"
    )
    bootstrap = tmp_path / "bootstrap.env"
    bootstrap.write_text("POSTGRES_PASSWORD=synthetic-admin\n", encoding="utf-8")
    provider = tmp_path / "provider.env"
    provider.write_text(
        "DART_API_KEY=synthetic-dart\nNAVER_NEWS_CLIENT_ID=synthetic-news\nNAVER_NEWS_CLIENT_SECRET=synthetic-secret\nMYSQL_PASSWORD=must-never-inject\n",
        encoding="utf-8",
    )
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("DART_", "NAVER_", "MYSQL_", "DOCUMENT_", "POSTGRES_", "NEWS_"))
    }
    env.update(
        DOCUMENTS_ENV_FILE=str(app),
        POSTGRES_ENV_FILE=str(bootstrap),
        DART_ENV_FILE=str(provider),
        NEWS_ENV_FILE=str(provider),
    )
    result = subprocess.run(
        [
            "docker",
            "compose",
            "--env-file",
            str(provider),
            "-f",
            "compose.pipeline.yaml",
            "-f",
            "compose.documents.yaml",
            "-f",
            "compose.dart.yaml",
            "-f",
            "compose.news.yaml",
            "--profile",
            "disclosures",
            "--profile",
            "news",
            "config",
            "--format",
            "json",
        ],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    services = json.loads(result.stdout)["services"]
    providers = {"DART_API_KEY", "NAVER_NEWS_CLIENT_ID", "NAVER_NEWS_CLIENT_SECRET"}
    for worker in ("dart-collector", "dart-publisher", "news-collector", "news-publisher"):
        keys = set(services[worker]["environment"])
        assert not any(key.startswith(("MYSQL_", "POSTGRES_")) for key in keys), worker
        expected = (
            {"DART_API_KEY"}
            if worker == "dart-collector"
            else {"NAVER_NEWS_CLIENT_ID", "NAVER_NEWS_CLIENT_SECRET"}
            if worker == "news-collector"
            else set()
        )
        assert keys & providers == expected, worker
        assert "DOCUMENT_PG_PASSWORD" in keys, worker
    assert "POSTGRES_PASSWORD" in services["postgres"]["environment"]

    collector = services["news-collector"]
    assert "--schedule" in collector["command"] and "--interval" not in collector["command"]
    assert any(
        v["target"] == "/app/news-polling.json" and v["read_only"] for v in collector["volumes"]
    )
