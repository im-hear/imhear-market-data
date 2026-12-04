import json


def test_republish_capture_preserves_live_identity(tmp_path):
    from test_ticks import frame

    from imhear_market_data.cli import captured_ticks

    path = tmp_path / "capture.jsonl"
    path.write_text(
        json.dumps({"kind": "sessionStart"})
        + "\n"
        + json.dumps(
            {
                "kind": "frame",
                "environment": "paper",
                "receivedAt": "2026-12-03T00:00:00+00:00",
                "frame": frame(),
            }
        )
        + "\n"
    )
    first = list(captured_ticks(path, "paper"))
    second = list(captured_ticks(path, "paper"))
    assert len(first) == 1
    assert first[0].dataset == "live-paper"
    assert first[0].event_id == second[0].event_id


def test_capture_environment_mismatch_fails(tmp_path):
    import pytest

    from imhear_market_data.cli import captured_ticks

    path = tmp_path / "capture.jsonl"
    path.write_text(json.dumps({"kind": "frame", "environment": "real"}) + "\n")
    with pytest.raises(ValueError, match="environment"):
        list(captured_ticks(path, "paper"))
