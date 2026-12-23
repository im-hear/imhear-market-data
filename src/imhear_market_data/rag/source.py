"""Input is an approved text export or the primary OpenDART filing, never search snippets."""

import io
import re
import unicodedata
from datetime import date, timedelta, timezone
from html.parser import HTMLParser
from typing import Literal, Self
from xml.etree import ElementTree
from zipfile import ZipFile

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, HttpUrl, model_validator

KST = timezone(timedelta(hours=9))
MAX_TEXT = 2_000_000
CHUNK_VERSION = 1


class Article(BaseModel):
    """Curated, attributed Wikinews text only. No arbitrary downloads."""

    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True, strict=True)
    slug: str = Field(pattern=r"^[a-z0-9-]{1,100}$")
    version: int = Field(ge=1, le=2147483647)
    symbol: str = Field(pattern=r"^[0-9A-Z]{6}$")
    url: HttpUrl
    license: Literal["CC-BY-2.5", "CC-BY-4.0"]
    published_date: date
    published_at: AwareDatetime | None = None
    collected_at: AwareDatetime
    text: str = Field(min_length=1, max_length=MAX_TEXT)

    @model_validator(mode="after")
    def check(self) -> Self:
        if (
            self.url.scheme != "https"
            or self.url.host not in {"en.wikinews.org", "ko.wikinews.org"}
            or self.url.username
            or self.url.password
            or not self.url.path.startswith("/wiki/")
            or self.url.port != 443
        ):
            raise ValueError("Unexpected news origin")
        if self.published_at and self.published_at > self.collected_at:
            raise ValueError("Invalid timestamps")
        if self.published_date > self.collected_at.astimezone(KST).date():
            raise ValueError("Future article")
        return self


def clean(value: str) -> str:
    text = unicodedata.normalize("NFC", value)
    text = re.sub(r"[\x00-\x08\x0b-\x1f\x7f\u200b\ufeff]", " ", text)
    return "\n".join(line for part in text.splitlines() if (line := " ".join(part.split())))


class _FilingHTML(HTMLParser):
    """Some exchange notices use HTML with unclosed meta and br tags in the .xml file."""

    def __init__(self):
        super().__init__()
        self.in_body = False
        self.complete = False
        self.ignore = []
        self.parts = []

    def handle_starttag(self, tag, attrs):
        if tag == "body" and not self.complete:
            self.in_body = True
        if self.in_body and tag in {"script", "style", "binary", "template"}:
            self.ignore.append(tag)

    def handle_endtag(self, tag):
        if self.ignore:
            if tag == self.ignore[-1]:
                self.ignore.pop()
        elif tag == "body" and self.in_body:
            self.in_body = False
            self.complete = True

    def handle_data(self, data):
        if self.in_body and not self.ignore and data.strip():
            self.parts.append(data)


def extract(archive: bytes, receipt: str) -> str:
    with ZipFile(io.BytesIO(archive)) as z:
        files = [f for f in z.infolist() if f.filename.lower() == receipt + ".xml"]
        if len(files) != 1 or files[0].file_size > 16_000_000:
            raise ValueError("Expected one bounded primary document")
        raw = z.read(files[0])
    # Accept Korean filings with a declared legacy encoding, reject DTDs before parsing.
    encoding = "cp949" if re.search(b"(?i)euc-kr|cp949", raw[:120]) else "utf-8-sig"
    xml = raw.decode(encoding)
    if "<!DOCTYPE" in xml.upper() or "<!ENTITY" in xml.upper():
        raise ValueError("DTD not allowed")
    if re.match(r"\s*<html(?:\s|>)", xml, re.IGNORECASE):
        parser = _FilingHTML()
        parser.feed(xml)
        parser.close()
        text = clean("\n".join(parser.parts))
        if not parser.complete or not text:
            raise ValueError("Missing or incomplete HTML filing body")
        return text
    try:
        root = ElementTree.fromstring(xml)
    except ElementTree.ParseError:
        # Issuers sometimes submit unescaped ampersands in text or ENG attributes.
        # Keep CDATA and valid references intact. Still reject malformed structure.
        parts = re.split(r"(<!\[CDATA\[.*?\]\]>)", xml, flags=re.DOTALL)
        for i in range(0, len(parts), 2):
            parts[i] = re.sub(
                r"&(?!amp;|lt;|gt;|quot;|apos;|#[0-9]+;|#x[0-9a-fA-F]+;)", "&amp;", parts[i]
            )
        root = ElementTree.fromstring("".join(parts))
    body = root.find(".//BODY")
    if body is None:
        raise ValueError("Missing filing body")
    for node in body.iter():
        if node.tag in {"SCRIPT", "STYLE", "BINARY"}:
            node.clear()
    return clean("\n".join(body.itertext()))


def split(text: str):
    """Non-overlapping [start,end) Unicode offsets into normalized text."""
    if not text or len(text) > MAX_TEXT:
        raise ValueError("Empty or oversized document")
    start = 0
    while start < len(text):
        end = min(len(text), start + 800)
        if end < len(text):
            for delimiter in ("\n", " "):
                boundary = text.rfind(delimiter, start + 400, end)
                if boundary >= 0:
                    end = boundary + 1
                    break
        yield start, end, text[start:end]
        start = end
