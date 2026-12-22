"""Parse Retry-After without retaining any provider response body."""

from datetime import UTC, datetime
from email.utils import parsedate_to_datetime


def retry_after(value):
    if not value:
        return 0
    try:
        if value.isdigit():
            return int(value)
        deadline = parsedate_to_datetime(value)
        if deadline.tzinfo is None:
            return 0
        return max(0, (deadline - datetime.now(UTC)).total_seconds())
    except (ValueError, TypeError, OverflowError):
        return 0
