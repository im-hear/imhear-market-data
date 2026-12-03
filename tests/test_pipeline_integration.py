import json
import os
import subprocess
import sys
import time
import uuid

import pytest

from imhear_market_data.broker import Sender, consume_batch, consumer, ensure_topics, topics
from imhear_market_data.replay import synthetic
from imhear_market_data.storage import connect, migrate, publish_outbox

pytestmark = pytest.mark.skipif(
    os.getenv("PIPELINE_INTEGRATION") != "1", reason="Requires local Kafka and MySQL"
)


@pytest.mark.parametrize("point", ["before-db-commit", "after-db-commit", "after-offset-commit"])
def test_process_crash_recovery_and_offsets(point, tmp_path):
    dataset = "replay-" + uuid.uuid4().hex
    ensure_topics(dataset)
    db = connect()
    migrate(db)
    trades = list(synthetic(3, dataset))
    Sender(topics(dataset)[0]).send_many([(t.symbol, t.wire()) for t in trades])
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "imhear_market_data.cli",
            "consume",
            "--dataset",
            dataset,
            "--group",
            dataset,
            "--batch-size",
            "3",
            "--metrics",
            str(tmp_path / "metrics.jsonl"),
            "--failpoint",
            point,
        ],
        timeout=40,
        capture_output=True,
    )
    assert result.returncode == 86, result.stderr.decode()
    with db.cursor() as cursor:
        cursor.execute("SELECT COUNT(*) AS n FROM ticks WHERE dataset=%s", (dataset,))
        assert cursor.fetchone()["n"] == (0 if point == "before-db-commit" else 3)
    db.commit()
    client = consumer(dataset, dataset)
    try:
        deadline = time.monotonic() + 20
        recovered = {"input": 0}
        while time.monotonic() < deadline:
            recovered = consume_batch(client, db, dataset, 3, 0.2)
            if recovered["input"]:
                break
            if point == "after-offset-commit" and client.assignment():
                break
        if point == "after-offset-commit":
            assert recovered["input"] == 0
        else:
            assert recovered["input"] == 3
            assert recovered["inserted"] == (3 if point == "before-db-commit" else 0)
        with db.cursor() as cursor:
            cursor.execute("SELECT volume,version FROM bars WHERE dataset=%s", (dataset,))
            assert cursor.fetchone() == {"volume": 3, "version": 1}
    finally:
        client.close()
        db.close()


def test_outbox_crash_redelivery_and_versioned_consumption(tmp_path):
    from imhear_market_data.storage import store_batch

    dataset = "replay-" + uuid.uuid4().hex
    ensure_topics(dataset)
    db = connect()
    migrate(db)
    store_batch(db, list(synthetic(2, dataset)))
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "imhear_market_data.cli",
            "outbox",
            "--dataset",
            dataset,
            "--once",
            "--failpoint",
            "after-outbox-send",
        ],
        timeout=40,
        capture_output=True,
    )
    assert result.returncode == 86, result.stderr.decode()
    sender = Sender(topics(dataset)[1])
    assert publish_outbox(db, sender.send, dataset) == 1
    assert publish_outbox(db, sender.send, dataset) == 0
    client = consumer(dataset, dataset, kind=1)
    messages = []
    try:
        deadline = time.monotonic() + 20
        while len(messages) < 2 and time.monotonic() < deadline:
            messages.extend(client.consume(2, timeout=0.5))
        assert len(messages) == 2
        payloads = [json.loads(message.value()) for message in messages]
        assert payloads[0]["eventId"] == payloads[1]["eventId"]
        # Reference consuming projection uses snapshots and monotonic versions.
        state = {}
        for payload in payloads:
            key = (payload["dataset"], payload["symbol"], payload["minute"])
            if key not in state or payload["version"] > state[key]["version"]:
                state[key] = payload
        assert len(state) == 1
        assert next(iter(state.values()))["volume"] == 2
    finally:
        client.close()
        db.close()
