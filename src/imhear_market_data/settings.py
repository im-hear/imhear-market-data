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


DATASET_PATTERN = r"^(live-(kiwoom-)?(paper|real)|replay-[a-z0-9_-]{1,48})$"

KIWOOM_ENDPOINTS = {
    "paper": ("https://mockapi.kiwoom.com", "wss://mockapi.kiwoom.com:10000/api/dostk/websocket"),
    "real": ("https://api.kiwoom.com", "wss://api.kiwoom.com:10000/api/dostk/websocket"),
}


def provider() -> str:
    value = os.getenv("MARKET_PROVIDER", "kis")
    if value not in {"kis", "kiwoom"}:
        raise ValueError("MARKET_PROVIDER must be kis or kiwoom")
    return value


def live_dataset(name: str, env: str) -> str:
    if name not in {"kis", "kiwoom"} or env not in ENDPOINTS:
        raise ValueError("Invalid provider/environment")
    return f"live-{'kiwoom-' if name == 'kiwoom' else ''}{env}"


def tick_source(dataset: str) -> str:
    import re

    if not re.fullmatch(DATASET_PATTERN, dataset):
        raise ValueError("Invalid dataset")
    name = "kiwoom" if dataset.startswith(("live-kiwoom-", "replay-kiwoom-")) else "kis"
    return f"{name}-ticks"


def environment() -> str:
    variable = "KIWOOM_ENV" if provider() == "kiwoom" else "KIS_ENV"
    value = os.getenv(variable, "")
    if value not in ENDPOINTS:
        raise ValueError(f"{variable} must be explicitly set to paper or real")
    return value
