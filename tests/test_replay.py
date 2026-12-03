import io
import json

import pytest

from imhear_market_data.replay import replay, synthetic
from imhear_market_data.ticks import Tick


def test_replay_order_duplicates_and_namespace():
    source = io.StringIO("\n".join(t.wire().decode() for t in synthetic(3, "replay-fixture")))

    class Sink:
        def __init__(self):
            self.trades = []

        def send(self, key, value):
            self.trades.append(Tick.from_wire(value))

    sink = Sink()
    replay(source, sink, "replay-test", 0, 2, 2)
    assert [t.cumulative_volume for t in sink.trades] == [2, 1, 1, 3]
    assert all(t.dataset == "replay-test" for t in sink.trades)
    assert sink.trades[1].event_id == sink.trades[2].event_id


def test_forged_identity_rejected():
    tick = next(synthetic(1, "replay-test"))
    payload = json.loads(tick.wire())
    payload["eventId"] = "0" * 64
    with pytest.raises(ValueError, match="ID"):
        Tick.from_wire(json.dumps(payload).encode())


def test_dataset_case_cannot_alias_mysql_namespace():
    from imhear_market_data.broker import topics

    with pytest.raises(ValueError):
        topics("replay-Test")
    with pytest.raises(ValueError):
        next(synthetic(1, "replay-Test"))
