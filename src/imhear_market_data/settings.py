"""Explicit environment selection; credentials never have defaults."""

import os

ENDPOINTS = {
    "paper": (
        "https://openapivts.koreainvestment.com:29443",
        "ws://ops.koreainvestment.com:31000/tryitout",
    ),
    "real": (
        "https://openapi.koreainvestment.com:9443",
        "ws://ops.koreainvestment.com:21000/tryitout",
    ),
}


def environment() -> str:
    value = os.getenv("KIS_ENV", "")
    if value not in ENDPOINTS:
        raise ValueError("KIS_ENV must be explicitly set to paper or real")
    return value
