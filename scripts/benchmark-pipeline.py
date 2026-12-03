"""Drain an isolated synthetic Kafka backlog; measure each configuration in a new process."""

import argparse
import json
import resource
import time
import uuid

from imhear_market_data.broker import Sender, consume_batch, consumer, ensure_topics, topics
from imhear_market_data.replay import synthetic
from imhear_market_data.storage import connect, migrate


def percentile(values, fraction):
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int((len(ordered) - 1) * fraction))]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch-size", type=int, required=True)
    parser.add_argument("--count", type=int, default=1000)
    args = parser.parse_args()
    if not 1 <= args.batch_size <= 1000 or not 1 <= args.count <= 100000:
        parser.error("batch-size 1..1000 and count 1..100000 required")
    dataset = "replay-bench-" + uuid.uuid4().hex[:16]
    ensure_topics(dataset)
    db = connect()
    migrate(db)
    sender = Sender(topics(dataset)[0])
    pending = []
    for trade in synthetic(args.count, dataset):
        pending.append((trade.symbol, trade.wire()))
        if len(pending) == 500:
            sender.send_many(pending)
            pending.clear()
    if pending:
        sender.send_many(pending)
    client = consumer(dataset, dataset)
    db_times, lags = [], []
    processed = 0
    deadline = time.monotonic() + 180
    started = None
    try:
        while processed < args.count:
            if time.monotonic() > deadline:
                raise TimeoutError("Benchmark failed to drain its input")
            before = time.perf_counter()
            batch = consume_batch(client, db, dataset, args.batch_size, 0.1)
            if not batch["input"]:
                continue
            if started is None:
                started = before
            processed += batch["inserted"]
            db_times.append(batch["dbMs"])
            lags.extend(batch["kafkaToDbMs"])
        elapsed = time.perf_counter() - started
        with db.cursor() as cursor:
            cursor.execute("SELECT SUM(volume) AS volume FROM bars WHERE dataset=%s", (dataset,))
            volume = int(cursor.fetchone()["volume"])
        assert volume == args.count
        print(
            json.dumps(
                {
                    "dataset": dataset,
                    "mode": "synthetic-backlog-drain",
                    "count": args.count,
                    "batchSize": args.batch_size,
                    "dbCommits": len(db_times),
                    "seconds": elapsed,
                    "tradesPerSecond": processed / elapsed,
                    "dbBatchP95Ms": percentile(db_times, 0.95),
                    "kafkaToDbP95Ms": percentile(lags, 0.95),
                    "maxRssPlatformUnits": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                    "volumeVerified": volume,
                }
            )
        )
    finally:
        client.close()
        db.close()


if __name__ == "__main__":
    main()
