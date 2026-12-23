"""Collect only explicitly licensed text from Korea Policy Briefing."""

import argparse
import hashlib
import json
import re
import time
from datetime import UTC, datetime, timedelta
from html.parser import HTMLParser
from pathlib import Path

import httpx

from imhear_market_data.documents.postgres import connect

from .source import KST, MAX_TEXT, clean
from .store import Document, _lock, save

LIST = "https://www.korea.kr/news/policyNewsList.do"
DETAIL = "https://www.korea.kr/news/policyNewsView.do?newsId="


class Body(HTMLParser):
    def __init__(self):
        super().__init__()
        self.meta = {}
        self.depth = 0
        self.paragraph = False
        self.parts = []
        self.done = False

    def handle_starttag(self, tag, attrs):
        attr = dict(attrs)
        if tag == "meta" and attr.get("property"):
            self.meta[attr["property"]] = attr.get("content")
        if tag == "div":
            if self.depth:
                self.depth += 1
            elif not self.done and attr.get("class") == "view_cont":
                self.depth = 1
        if self.depth == 1 and tag == "p":
            self.paragraph = True
            self.parts.append("\n")
        if tag in {"script", "style", "figure", "iframe", "template"}:
            self.paragraph = False

    def handle_endtag(self, tag):
        if tag == "p":
            self.paragraph = False
        if tag == "div" and self.depth:
            self.depth -= 1
            if not self.depth:
                self.done = True

    def handle_data(self, data):
        if self.depth == 1 and self.paragraph:
            self.parts.append(data)


def parse(html, number, now, days):
    _, start, rest = html.partition("<!-- S: kogl -->")
    license_block, end, _ = rest.partition("<!--// E: kogl -->")
    if not (
        start
        and end
        and 'src="/images/v5/common/open_type_01.png"' in license_block
        and "텍스트에 한하여 공공누리 제1유형(출처표시)" in license_block
    ):
        return None
    page = Body()
    page.feed(html)
    page.close()
    if page.meta.get("og:url") != DETAIL + number or not page.done:
        raise ValueError("Unexpected article")
    published = datetime.fromisoformat(page.meta.get("article:published_time") or "")
    if not published.tzinfo or not now - timedelta(days=days) <= published <= now:
        return None
    body = clean("".join(page.parts))
    if not body or len(body) > MAX_TEXT:
        raise ValueError("Invalid body")
    return published, body


def fetch(client, url):
    started = time.monotonic()
    with client.stream("GET", url, headers={"Accept-Encoding": "identity"}) as response:
        response.raise_for_status()
        if response.headers.get("content-type", "").split(";")[0] != "text/html":
            raise ValueError("Unexpected content type")
        data = bytearray()
        for block in response.iter_bytes(65536):
            if len(data) + len(block) > 3_000_000 or time.monotonic() - started > 30:
                raise ValueError("Page exceeds budget")
            data.extend(block)
        return data.decode("utf-8")


def persist(db, number, symbol, published, now, body):
    key = f"policy:{number}:{symbol}"
    with db.transaction():
        row = _lock(db, key)
        if row and (
            row["deleted"]
            or row["collected_at"] >= now
            or (
                row["fingerprint"] == hashlib.sha256(body.encode()).hexdigest()
                and row["published_at"] == published
            )
        ):
            return False
        doc = Document(
            key,
            row["revision"] + 1 if row else 1,
            "policy",
            symbol,
            DETAIL + number,
            "KOGL-1 (대한민국 정책브리핑)",
            published.astimezone(KST).date(),
            published,
            now,
        )
        return save(db, doc, body)


def matching(body, targets):
    for item in targets:
        name = item["query"]
        if len(name) < 3 or not re.fullmatch("[0-9]{6}", item["symbol"]):
            continue
        if re.search(
            r"(?<![가-힣a-zA-Z0-9])"
            + re.escape(name)
            + r"(?:에서|으로|은|는|이|가|을|를|의|와|과|도|에)?(?![가-힣a-zA-Z0-9])",
            body,
        ):
            yield item["symbol"]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--targets", type=Path, default=Path("config/news-kospi-targets.json"))
    parser.add_argument("--limit", type=int, default=10, choices=range(1, 31))
    parser.add_argument("--days", type=int, default=7, choices=range(1, 31))
    args = parser.parse_args()
    targets = json.loads(args.targets.read_text())
    changed = failures = approved = 0
    with (
        connect() as db,
        httpx.Client(timeout=10, trust_env=False, follow_redirects=False) as client,
    ):
        numbers = list(
            dict.fromkeys(
                re.findall(
                    r' href="/news/policyNewsView.do\?newsId=([0-9]{9})"', fetch(client, LIST)
                )
            )
        )[: args.limit]
        if not numbers:
            raise ValueError("Empty listing")
        for number in numbers:
            time.sleep(1)
            try:
                html = fetch(client, DETAIL + number)
                now = datetime.now(UTC)
                parsed = parse(html, number, now, args.days)
                if parsed:
                    approved += 1
                    published, body = parsed
                    for symbol in matching(body, targets):
                        changed += persist(db, number, symbol, published, now, body)
            except (ValueError, httpx.HTTPError) as exc:
                failures += 1
                print(number, type(exc).__name__)
    print(
        json.dumps(
            dict(checked=len(numbers), approved=approved, changed=changed, failures=failures)
        )
    )
    return int(bool(failures))


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        raise SystemExit(f"Collection failed ({type(exc).__name__})") from None
