"""Explicit operating universe; market membership is checked against DART responses."""

import json
import re
from pathlib import Path

DEFAULT_TARGETS = Path(__file__).with_name("kospi-majors.json")


def load_targets(path: Path = DEFAULT_TARGETS) -> frozenset[str]:
    # Bound operator-supplied files as well as provider responses.
    with path.open("rb") as stream:
        data = stream.read(128_001)
    if len(data) > 128_000:
        raise ValueError("DART target file is too large")
    rows = json.loads(data)
    if not isinstance(rows, list) or not 1 <= len(rows) <= 500:
        raise ValueError("DART targets must contain 1..500 companies")
    codes = set()
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError("Invalid DART target")
        code, name = row.get("stockCode"), row.get("name")
        if (
            not isinstance(code, str)
            or not re.fullmatch(r"[0-9A-Z]{6}", code)
            or code in codes
            or not isinstance(name, str)
            or not name.strip()
            or len(name) > 300
        ):
            raise ValueError("Invalid or duplicate DART target")
        codes.add(code)
    return frozenset(codes)
