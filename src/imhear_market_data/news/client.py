"""NAVER API HUB adapter; fixed destination and bounded, credential-safe requests."""

import hashlib
import json
import random
import re
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from html.parser import HTMLParser
from urllib.parse import urlsplit

import httpx

from imhear_market_data.core.http_retry import retry_after


class NewsError(RuntimeError):
    def __init__(
        self,
        code: str,
        *,
        retryable: bool = False,
        retry_after: float = 0,
        reset_at: datetime | None = None,
    ):
        super().__init__(f"News collection failed ({code})")
        self.code = code
        self.retryable = retryable
        self.retry_after = retry_after
        self.reset_at = reset_at


class PlainText(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.parts = []
        self.hidden = 0

    def handle_starttag(self, tag, attrs):
        if tag in {"script", "style"}:
            self.hidden += 1

    def handle_endtag(self, tag):
        if tag in {"script", "style"}:
            self.hidden = max(0, self.hidden - 1)

    def handle_data(self, data):
        if not self.hidden:
            self.parts.append(data)


def plain(value: str) -> str:
    parser = PlainText()
    parser.feed(value)
    return "".join(parser.parts).strip()


def url(value: str) -> str:
    parsed = urlsplit(value)
    if (
        len(value) > 2048
        or parsed.scheme not in {"http", "https"}
        or not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or any(c.isspace() or ord(c) < 32 for c in value)
    ):
        raise ValueError("Invalid news source URL")
    return value


@dataclass(frozen=True)
class Document:
    raw: dict
    collected_at: datetime
    published_at: datetime

    @classmethod
    def parse(cls, item: dict, collected_at: datetime):
        if not isinstance(item, dict):
            raise ValueError("Invalid news item")
        for key in ["title", "description", "pubDate", "link", "originallink"]:
            if not isinstance(item.get(key), str):
                raise ValueError("Invalid news field")
        if not 1 <= len(item["title"]) <= 2000 or len(item["description"]) > 20000:
            raise ValueError("Invalid news text length")
        if not plain(item["title"]):
            raise ValueError("Empty news title")
        url(item["link"])
        if item["originallink"]:
            url(item["originallink"])
        published = parsedate_to_datetime(item["pubDate"])
        if published.tzinfo is None:
            raise ValueError("News publication timezone required")
        return cls(item, collected_at, published.astimezone(UTC))

    @property
    def identity(self):
        # Preserve the original link, including its query. Do not guess tracking parameters.
        return hashlib.sha256((self.raw["originallink"] or self.raw["link"]).encode()).hexdigest()

    def content(self):
        return {
            "title": plain(self.raw["title"]),
            "summary": plain(self.raw["description"]),
            "originalUrl": self.raw["originallink"] or self.raw["link"],
            "providerUrl": self.raw["link"],
            "publishedAt": self.published_at.isoformat(),
        }

    @property
    def fingerprint(self):
        # Search highlighting differs across keywords; that alone is not an article revision.
        content = self.content()
        # The provider's passage is query-dependent even after removing highlighting.
        content.pop("summary")
        data = json.dumps(content, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(data.encode()).hexdigest()

    def payload(self):
        return {
            "schemaVersion": 1,
            "documentId": f"naver-news:{self.identity}",
            "documentType": "news-search-result",
            "source": "naver-api-hub",
            "contentHash": self.fingerprint,
            "summaryType": "provider-search-snippet",
            "collectedAt": self.collected_at.isoformat(),
            **self.content(),
            "raw": self.raw,
        }


@dataclass(frozen=True)
class Page:
    documents: list[Document]
    total: int


class NewsClient:
    ENDPOINT = "https://naverapihub.apigw.ntruss.com/search/v1/news"

    def __init__(
        self,
        client_id: str,
        secret: str,
        *,
        client=None,
        reserve=None,
        sleep=time.sleep,
        before_request=None,
    ):
        if not client_id or not secret or len(client_id) > 256 or len(secret) > 256:
            raise ValueError("NAVER API HUB credentials are required")
        if any(c.isspace() for c in client_id + secret):
            raise ValueError("Invalid NAVER credentials")
        self._headers = {"X-NCP-APIGW-API-KEY-ID": client_id, "X-NCP-APIGW-API-KEY": secret}
        self._client = client or httpx.Client(timeout=20, follow_redirects=False, trust_env=False)
        self._sleep = sleep
        self._reserve = reserve or (lambda: None)
        self._before_request = before_request or (lambda: None)

    def close(self):
        self._client.close()

    def page(self, query: str, start: int, display=100) -> Page:
        if not 1 <= len(query.strip()) <= 200 or not 1 <= start <= 1000 or not 1 <= display <= 100:
            raise ValueError("Invalid news query or pagination")
        for attempt in range(3):
            cause = None
            self._reserve()
            self._sleep(0.5)
            self._before_request()
            try:
                with self._client.stream(
                    "GET",
                    self.ENDPOINT,
                    headers=self._headers,
                    params={
                        "query": query,
                        "start": start,
                        "display": display,
                        "sort": "date",
                        "format": "json",
                    },
                ) as response:
                    if response.status_code >= 500:
                        wait = retry_after(response.headers.get("Retry-After"))
                        raise NewsError(
                            f"http-{response.status_code}", retryable=wait <= 30, retry_after=wait
                        )
                    if response.status_code == 429:
                        wait = retry_after(response.headers.get("Retry-After"))
                        raise NewsError(
                            "quota" if wait <= 86400 else "quota-retry-after-too-long",
                            retry_after=wait,
                        )
                    if response.status_code != 200:
                        raise NewsError(
                            "quota"
                            if response.status_code == 429
                            else f"http-{response.status_code}"
                        )
                    data, size = [], 0
                    for chunk in response.iter_bytes():
                        size += len(chunk)
                        if size > 2_000_000:
                            raise NewsError("response-too-large")
                        data.append(chunk)
                    body = json.loads(b"".join(data))
                if (
                    not isinstance(body, dict)
                    or type(body.get("total")) is not int
                    or body["total"] < 0
                ):
                    raise ValueError
                if (
                    body.get("start") != start
                    or type(body.get("display")) is not int
                    or not 0 <= body["display"] <= display
                ):
                    raise ValueError
                rows = body.get("items")
                if not isinstance(rows, list) or len(rows) > display:
                    raise ValueError
                if not rows and start <= body["total"]:
                    raise NewsError("page-disappeared", retryable=True)
                now = datetime.now(UTC)
                return Page([Document.parse(row, now) for row in rows], body["total"])
            except httpx.HTTPError as exc:
                error = NewsError("transport", retryable=True)
                cause = exc
            except (ValueError, TypeError, KeyError, OverflowError) as exc:
                raise NewsError("invalid-response") from exc
            except NewsError as exc:
                error = exc
            if not error.retryable or attempt == 2:
                raise error from cause
            self._sleep(max(2**attempt + random.uniform(0, 1), error.retry_after))
        raise AssertionError("Unreachable")


def target(symbol: str, query: str):
    if not re.fullmatch(r"[0-9A-Z]{6}", symbol) or not 1 <= len(query.strip()) <= 200:
        raise ValueError("Provide a six-character symbol and explicit news search query")
