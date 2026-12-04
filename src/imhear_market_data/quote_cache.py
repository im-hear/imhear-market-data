"""Redis is recoverable derived state, not the authority for source prices."""

import os
import re

import redis

from imhear_market_data.broker import topic
from imhear_market_data.processing import latest_quote, order_key

COMPARE_AND_SET = """
local previous = redis.call('HGET', KEYS[1], 'order')
if previous and previous > ARGV[1] then return 0 end
if previous == ARGV[1] then
  local id = redis.call('HGET', KEYS[1], 'eventId')
  if id ~= ARGV[2] then return redis.error_reply('quote identity conflict') end
end
redis.call('HSET', KEYS[1], 'order', ARGV[1], 'eventId', ARGV[2], 'payload', ARGV[3])
return 1
"""


def cache_client():
    return redis.Redis.from_url(
        os.getenv("REDIS_URL", "redis://127.0.0.1:16379/0"),
        decode_responses=True,
        socket_timeout=5,
        socket_connect_timeout=5,
    )


def cache_key(dataset, symbol):
    topic(dataset)
    if not re.fullmatch(r"[0-9]{6}", symbol):
        raise ValueError("Invalid symbol")
    return f"imhear:quote:v1:{dataset}:{symbol}"


def put_quote(client, tick):
    # A single Lua operation avoids GET/SET races; order is text, not Lua double.
    return client.eval(
        COMPARE_AND_SET,
        1,
        cache_key(tick.dataset, tick.symbol),
        order_key(tick),
        tick.event_id,
        tick.wire().decode(),
    )


def recover_quote(db, client, dataset, symbol):
    tick = latest_quote(db, dataset, symbol)
    if tick is not None:
        put_quote(client, tick)
    return tick


def quote_view(tick, now, max_age_seconds):
    if max_age_seconds <= 0 or now.tzinfo is None:
        raise ValueError("Invalid freshness policy")
    if tick is None:
        return {
            "status": "unavailable",
            "price": None,
            "asOf": None,
            "eligibleForSimulation": False,
        }
    age = (now - tick.event_time).total_seconds()
    # PROVISIONAL POLICY: 30s is a configurable initial proposal, not an approved trading rule.
    status = (
        "sample"
        if tick.dataset.startswith("replay-")
        else "future"
        if age < 0
        else "stale"
        if age > max_age_seconds
        else "fresh"
    )
    return {
        "schemaVersion": 1,
        "dataset": tick.dataset,
        "symbol": tick.symbol,
        "price": str(tick.price),
        "currency": "KRW",
        "asOf": tick.event_time.isoformat(),
        "receivedAt": tick.received_at.isoformat(),
        "eventId": tick.event_id,
        "status": status,
        "coverage": "unknown",
        "eligibleForSimulation": status == "fresh",
        "policyVersion": "provisional-v1",
        "maxAgeSeconds": max_age_seconds,
    }
