"""Bounded replay of captured frames or versioned synthetic trade fixtures."""

import json
import time
from datetime import UTC, datetime, timedelta

from imhear_market_data.ticks import Tick, parse_frame


def synthetic(count: int, dataset: str):
    start = datetime(2026, 1, 5, 0, 0, tzinfo=UTC)
    for index in range(count):
        yield Tick(
            dataset=dataset,
            symbol="005930",
            event_time=start + timedelta(seconds=index // 10),
            received_at=start + timedelta(milliseconds=index * 100),
            price=str(70000 + index % 100),
            volume=1,
            cumulative_volume=index + 1,
        )


def read_trades(source, dataset: str):
    while line := source.readline(1024 * 1024 + 1):
        if len(line) > 1024 * 1024:
            raise ValueError("Replay input line too large")
        payload = json.loads(line)
        if "frame" in payload:
            yield from parse_frame(
                payload["frame"], dataset, datetime.fromisoformat(payload["receivedAt"])
            )
        else:
            trade = Tick.from_wire(line.encode())
            yield Tick.model_validate({**trade.model_dump(), "dataset": dataset})


def replay(source, sender, dataset: str, rate: float, reverse_window: int, duplicate_every: int):
    if not dataset.startswith("replay-"):
        raise ValueError("Replay requires an isolated replay- dataset")
    buffer = []
    count = 0
    started = time.monotonic()

    def send_window():
        nonlocal count
        for trade in reversed(buffer):
            count += 1
            if rate:
                time.sleep(max(0, started + count / rate - time.monotonic()))
            sender.send(trade.symbol, trade.wire())
            if duplicate_every and count % duplicate_every == 0:
                sender.send(trade.symbol, trade.wire())
        buffer.clear()

    for trade in read_trades(source, dataset):
        buffer.append(trade)
        if len(buffer) >= reverse_window:
            send_window()
    send_window()
    return count
