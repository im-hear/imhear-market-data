"""Read-time aggregation of observed minutes; never invent missing trades."""

import hashlib
import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal


def aggregate_bars(bars, interval_minutes):
    if interval_minutes not in (1, 5, 15, 30, 60):
        raise ValueError("Unsupported chart interval")
    sources = {bar["source"] for bar in bars}
    if len(sources) > 1 or not sources <= {
        "kis-ticks",
        "kiwoom-ticks",
        "kis-rest-minute",
        "kiwoom-rest-minute",
    }:
        raise ValueError("Mixed or unsupported chart sources")
    if interval_minutes == 1:
        return [dict(bar) for bar in bars]
    groups = {}
    for bar in sorted(bars, key=lambda b: b["start"]):
        start = datetime.fromisoformat(bar["start"])
        if start.tzinfo is None or bar["intervalSeconds"] != 60:
            raise ValueError("Expected aware one-minute bars")
        start = start.astimezone(UTC)
        bucket = start.replace(
            minute=start.minute // interval_minutes * interval_minutes, second=0, microsecond=0
        ).isoformat()
        groups.setdefault(bucket, []).append(bar)
    result = []
    for start, members in groups.items():
        # Component revisions change even when another minute has a larger version.
        revisions = [(b["start"], b["version"]) for b in members]
        result.append(
            {
                "start": start,
                "intervalSeconds": interval_minutes * 60,
                "open": members[0]["open"],
                "close": members[-1]["close"],
                "high": str(max(Decimal(b["high"]) for b in members)),
                "low": str(min(Decimal(b["low"]) for b in members)),
                "volume": sum(b["volume"] for b in members),
                "revision": hashlib.sha256(json.dumps(revisions).encode()).hexdigest(),
                "observedMinutes": len(members),
                "source": members[0]["source"],
                "status": "provisional",
                "coverage": "unknown",
            }
        )
    return result


def validate_range(start, end, interval_minutes):
    if interval_minutes not in (1, 5, 15, 30, 60):
        raise ValueError("Unsupported chart interval")
    if (
        start.tzinfo is None
        or end.tzinfo is None
        or not start < end
        or end - start > timedelta(days=7)
    ):
        raise ValueError("Use aware [start,end) within seven days")
    # Reject clipped buckets: their OHLCV would depend on the query rather than the bucket.
    for boundary in (start, end):
        utc = boundary.astimezone(UTC)
        if utc.second or utc.microsecond or utc.minute % interval_minutes:
            raise ValueError("Align start and end with chart interval boundaries")
