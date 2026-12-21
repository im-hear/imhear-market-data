"""Provisional detection policy. DATA emits; BE owns recipients and notifications."""

import hashlib
import json
import re
from dataclasses import asdict, dataclass
from datetime import timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

from imhear_market_data.broker import topic
from imhear_market_data.core.krx import previous_trading_day
from imhear_market_data.processing import enqueue


@dataclass(frozen=True)
class Policy:
    # PROVISIONAL: user authorized initial values. Team must review before service use.
    max_age_seconds: int = 30
    cooldown_seconds: int = 300
    base_tolerance_seconds: int = 60

    def __post_init__(self):
        if any(type(v) is not int or v <= 0 for v in asdict(self).values()):
            raise ValueError("Policy durations must be positive integers")

    @property
    def version(self):
        digest = hashlib.sha256(json.dumps(asdict(self), sort_keys=True).encode()).hexdigest()[:12]
        return "provisional-v1-" + digest


def daily_stage(price, base):
    if base <= 0 or price <= 0:
        return None
    change = (price - base) * 100 / base
    stage = next((s for s in (10, 5, 3) if abs(change) >= s), None)
    return ("up" if change > 0 else "down", stage) if stage else None


def set_reference(
    db, dataset, symbol, business_date, reference_date, price, *, extra_closed=frozenset()
):
    topic(dataset)
    amount = Decimal(price)
    if (
        not re.fullmatch(r"[0-9]{6}", symbol)
        or not amount.is_finite()
        or not 0 < amount <= Decimal("999999999999")
        or amount != amount.to_integral_value()
        or reference_date >= business_date
    ):
        raise ValueError("Invalid explicit previous close reference")
    if reference_date != previous_trading_day(business_date, extra_closed=extra_closed):
        raise ValueError("Expected the immediately preceding KRX trading day")
    try:
        with db.cursor() as c:
            c.execute(
                "SELECT reference_date,price FROM processing_reference WHERE dataset=%s "
                "AND symbol=%s AND business_date=%s FOR UPDATE",
                (dataset, symbol, business_date),
            )
            old = c.fetchone()
            if old:
                if old["price"] != amount or old["reference_date"] != reference_date:
                    raise ValueError(
                        "Reference already set; corrections require explicit migration"
                    )
            else:
                c.execute(
                    "INSERT INTO processing_reference VALUES (%s,%s,%s,%s,%s)",
                    (dataset, symbol, business_date, reference_date, amount),
                )
        db.commit()
    except BaseException:
        db.rollback()
        raise


def detect(c, tick, policy, now):
    age = (now - tick.event_time).total_seconds()
    if age < 0 or age > policy.max_age_seconds:
        return
    day = tick.event_time.astimezone(ZoneInfo("Asia/Seoul")).date()
    c.execute(
        "SELECT reference_date,price FROM processing_reference "
        "WHERE dataset=%s AND symbol=%s AND business_date=%s",
        (tick.dataset, tick.symbol, day),
    )
    reference = c.fetchone()
    candidates = []
    if reference:
        match = daily_stage(tick.price, reference["price"])
        if match:
            direction, stage = match
            candidates.append(
                ("daily", direction, stage, reference["price"], str(reference["reference_date"]))
            )
    target = tick.event_time - timedelta(minutes=5)
    # PROVISIONAL: last processed trade at/before t-5m, at most 60s older; no invented baseline.
    c.execute(
        "SELECT t.price,t.event_time FROM ingestion_ticks t JOIN processing_seen s "
        "ON t.event_id=s.event_id WHERE t.dataset=%s AND t.symbol=%s "
        "AND t.event_time BETWEEN %s AND %s "
        "ORDER BY t.event_time DESC,t.cumulative_volume DESC LIMIT 1",
        (
            tick.dataset,
            tick.symbol,
            (target - timedelta(seconds=policy.base_tolerance_seconds)).replace(tzinfo=None),
            target.replace(tzinfo=None),
        ),
    )
    base = c.fetchone()
    if base:
        change = (tick.price - base["price"]) * 100 / base["price"]
        if abs(change) >= 2:
            candidates.append(
                (
                    "rolling5m",
                    "up" if change > 0 else "down",
                    2,
                    base["price"],
                    base["event_time"].isoformat() + "+00:00",
                )
            )
    for rule, direction, stage, base_price, base_at in candidates:
        scope = f"{day}:{rule}:{policy.version}"
        c.execute(
            "SELECT stage,event_time FROM processing_alert_state WHERE dataset=%s "
            "AND symbol=%s AND scope=%s AND direction=%s FOR UPDATE",
            (tick.dataset, tick.symbol, scope, direction),
        )
        previous = c.fetchone()
        # PROVISIONAL: daily stages only increase per direction/day; rolling direction cooldown.
        if previous and (
            rule == "daily"
            and stage <= previous["stage"]
            or rule == "rolling5m"
            and (tick.event_time.replace(tzinfo=None) - previous["event_time"]).total_seconds()
            < policy.cooldown_seconds
        ):
            continue
        data = {
            "rule": rule,
            "direction": direction,
            "stage": stage,
            "price": str(tick.price),
            "basePrice": str(base_price),
            "baseAsOf": base_at,
            "occurredAt": tick.event_time.isoformat(),
            "sourceEventId": tick.event_id,
            "policyVersion": policy.version,
            "policyStatus": "provisional",
            "sample": tick.dataset.startswith("replay-"),
        }
        enqueue(
            c,
            tick.dataset,
            tick.symbol,
            "price.alert",
            f"{scope}:{direction}:{tick.event_id}",
            data,
        )
        c.execute(
            "INSERT INTO processing_alert_state VALUES (%s,%s,%s,%s,%s,%s) "
            "ON DUPLICATE KEY UPDATE stage=VALUES(stage),event_time=VALUES(event_time)",
            (
                tick.dataset,
                tick.symbol,
                scope,
                direction,
                stage,
                tick.event_time.replace(tzinfo=None),
            ),
        )
