"""Finite document-worker retries and structured logs with no exception payloads."""

import json
import random
import re
import sys
import time
import uuid

import psycopg
from pymysql import InterfaceError, OperationalError

from imhear_market_data.broker import DeliveryError


def failure_info(error, provider_error):
    if isinstance(error, provider_error):
        code = (
            error.code if re.fullmatch(r"[A-Za-z0-9_-]{1,64}", error.code) else "PROVIDER_FAILURE"
        )
        return code, error.retryable
    if isinstance(error, psycopg.Error):
        state = error.sqlstate or ""
        if not state and isinstance(error, psycopg.OperationalError):
            # libpq startup errors often lack SQLSTATE. Inspect only bounded text;
            # neither the message nor any matched values cross the log boundary.
            message = str(error)[:8192].lower()
            if any(
                marker in message
                for marker in (
                    "password authentication failed",
                    "authentication failed",
                    "no pg_hba.conf entry",
                    "pg_hba.conf rejects connection",
                    "no password supplied",
                )
            ) or re.search(r'\brole "[^"\r\n]{1,512}" does not exist', message):
                return "DB_ACCESS_DENIED", False
            if re.search(r'\bdatabase "[^"\r\n]{1,512}" does not exist', message):
                return "DB_OPERATION_FAILED", False
        if state.startswith("28") or state == "42501":
            return "DB_ACCESS_DENIED", False
        if (
            state.startswith(("08", "40", "53"))
            or state in {"55P03", "57014", "57P01", "57P02", "57P03"}
            or (not state and isinstance(error, (psycopg.OperationalError, psycopg.InterfaceError)))
        ):
            return "DB_UNAVAILABLE", True
        return "DB_OPERATION_FAILED", False
    if isinstance(error, OperationalError):
        number = error.args[0] if error.args else None
        if number in {1044, 1045, 1142}:
            return "DB_ACCESS_DENIED", False
        if number in {1040, 1053, 1205, 1213, 2002, 2003, 2006, 2013, 2055}:
            return "DB_UNAVAILABLE", True
        return "DB_OPERATION_FAILED", False
    if isinstance(error, InterfaceError):
        return "DB_CONNECTION_CLOSED", bool(error.args and error.args[0] == 0)
    if isinstance(error, DeliveryError):
        return "KAFKA_DELIVERY_FAILED", error.retryable
    if isinstance(error, (ValueError, KeyError, FileNotFoundError)):
        return "INVALID_CONFIGURATION", False
    return "INTERNAL_ERROR", False


class RunContext:
    def __init__(self, worker, command, provider_error, *, max_retries=3, retry_window=120):
        self.worker, self.command, self.provider_error = worker, command, provider_error
        self.max_retries, self.retry_window = max_retries, retry_window
        self.run_id = uuid.uuid4().hex
        self.retries = 0
        self.failure_started = None
        self.exhausted = False
        self.begin("configure")

    def begin(self, stage):
        self.started = time.perf_counter()
        self.stage = stage

    def emit(self, status, **fields):
        event = {
            "status": status,
            "level": {
                "completed": "INFO",
                "retrying": "WARN",
                "failed": "ERROR",
                "stopped": "INFO",
            }[status],
            "runId": self.run_id,
            "worker": self.worker,
            "command": self.command,
            "stage": self.stage,
            "attempt": self.retries + 1,
            "elapsedMs": round((time.perf_counter() - self.started) * 1000, 3),
            **fields,
        }
        print(
            json.dumps(event),
            file=sys.stderr if status in {"failed", "retrying"} else sys.stdout,
            flush=True,
        )

    def reset_retries(self):
        self.retries, self.failure_started = 0, None
        self.exhausted = False

    def success(self, **result):
        self.emit("completed", **result)
        self.reset_retries()

    def retry(self, error):
        code, retryable = failure_info(error, self.provider_error)
        if not retryable or self.max_retries == 0:
            return None
        now = time.perf_counter()
        if self.failure_started is None:
            self.failure_started = now
        delay = min(30, 2 ** (self.retries + 1) + random.uniform(0, 1))
        delay = max(delay, getattr(error, "retry_after", 0))
        if (
            self.retries >= self.max_retries
            or now - self.failure_started + delay > self.retry_window
        ):
            self.exhausted = True
            return None
        self.retries += 1
        self.emit(
            "retrying",
            code=code,
            retryable=True,
            retryInSeconds=round(delay, 3),
            attempt=self.retries,
        )
        return delay

    def failed(self, error):
        code, retryable = failure_info(error, self.provider_error)
        self.emit("failed", code=code, retryable=retryable, retryExhausted=self.exhausted)
