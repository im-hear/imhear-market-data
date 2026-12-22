"""Bounded OpenDART reads. Never expose request URLs containing the API key."""

import hashlib
import io
import json
import random
import re
import time
import zipfile
from dataclasses import dataclass
from datetime import UTC, date, datetime
from xml.etree import ElementTree

import httpx
from pydantic import BaseModel, Field, field_validator

from imhear_market_data.core.http_retry import retry_after


class DartError(RuntimeError):
    def __init__(self, code: str, *, retryable: bool = False, retry_after: float = 0):
        super().__init__(f"DART request failed ({code})")
        self.code = code
        self.retryable = retryable
        self.retry_after = retry_after


class Disclosure(BaseModel):
    rcept_no: str = Field(pattern=r"^\d{14}$")
    corp_code: str = Field(pattern=r"^\d{8}$")
    stock_code: str = ""
    corp_name: str = Field(min_length=1, max_length=300)
    report_nm: str = Field(min_length=1, max_length=1000)
    rcept_dt: date

    @field_validator("report_nm")
    @classmethod
    def text(cls, value: str) -> str:
        if "\x00" in value:
            raise ValueError("Invalid DART text field")
        return value

    @field_validator("stock_code")
    @classmethod
    def stock(cls, value: str) -> str:
        value = value.strip()
        if value and not re.fullmatch(r"[0-9A-Z]{6}", value):
            raise ValueError("Invalid DART stock code")
        return value

    @field_validator("rcept_dt", mode="before")
    @classmethod
    def day(cls, value):
        if not isinstance(value, str) or not re.fullmatch(r"\d{8}", value):
            raise ValueError("Invalid DART receipt date")
        return datetime.strptime(value, "%Y%m%d").date()


@dataclass(frozen=True)
class Document:
    item: Disclosure
    raw: dict
    collected_at: datetime

    @property
    def fingerprint(self) -> str:
        value = json.dumps(self.raw, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(value.encode()).hexdigest()

    def event(self, revision: int) -> dict:
        return {
            "schemaVersion": 1,
            "eventId": f"dart:{self.item.rcept_no}:{revision}",
            "documentId": f"dart:{self.item.rcept_no}",
            "documentType": "disclosure",
            "source": "opendart",
            "version": revision,
            "contentHash": self.fingerprint,
            "symbol": self.item.stock_code or None,
            "corpCode": self.item.corp_code,
            "companyName": self.item.corp_name,
            "title": self.item.report_nm,
            "originalUrl": f"https://dart.fss.or.kr/dsaf001/main.do?rcpNo={self.item.rcept_no}",
            "publishedDate": self.item.rcept_dt.isoformat(),
            "publishedAt": None,
            "timePrecision": "date",
            "collectedAt": self.collected_at.isoformat(),
            "raw": self.raw,
        }


@dataclass(frozen=True)
class Page:
    documents: list[Document]
    total_pages: int


class DartClient:
    BASE = "https://opendart.fss.or.kr/api/"

    def __init__(self, key: str, *, client=None, sleep=time.sleep, interval: float = 0.5):
        if not re.fullmatch(r"[a-fA-F0-9]{40}", key):
            raise ValueError("DART_API_KEY must be a 40-character key")
        self._key = key
        self._client = client or httpx.Client(timeout=20, follow_redirects=False, trust_env=False)
        self._sleep = sleep
        self._interval = interval

    def close(self):
        self._client.close()

    def _get(self, endpoint: str, params: dict, *, limit: int = 2_000_000, attempts=3) -> bytes:
        for attempt in range(attempts):
            cause = None
            self._sleep(self._interval)
            try:
                with self._client.stream(
                    "GET", self.BASE + endpoint, params={**params, "crtfc_key": self._key}
                ) as response:
                    if response.status_code >= 500:
                        wait = retry_after(response.headers.get("Retry-After"))
                        raise DartError(
                            f"http-{response.status_code}", retryable=wait <= 30, retry_after=wait
                        )
                    if response.status_code != 200:
                        raise DartError(f"http-{response.status_code}")
                    chunks, size = [], 0
                    for chunk in response.iter_bytes():
                        size += len(chunk)
                        if size > limit:
                            raise DartError("response-too-large")
                        chunks.append(chunk)
                    return b"".join(chunks)
            except httpx.HTTPError as exc:
                error = DartError("transport", retryable=True)
                cause = exc
            except DartError as exc:
                error = exc
            if not error.retryable or attempt == attempts - 1:
                raise error from cause
            self._sleep(max(min(2**attempt + random.uniform(0, 1), 8), error.retry_after))
        raise AssertionError("Unreachable")

    def original(self, receipt: str) -> bytes:
        if not re.fullmatch(r"[0-9]{14}", receipt):
            raise ValueError("Invalid receipt number")
        return self._get("document.xml", {"rcept_no": receipt}, limit=8_000_000)

    def page(self, day: date, number: int, corp_code: str = "", *, corp_cls: str = "") -> Page:
        if number < 1 or (corp_code and not re.fullmatch(r"\d{8}", corp_code)):
            raise ValueError("Invalid DART page or corporation code")
        if corp_cls not in {"", "Y", "K", "N", "E"}:
            raise ValueError("Invalid DART market")
        params = {
            "bgn_de": day.strftime("%Y%m%d"),
            "end_de": day.strftime("%Y%m%d"),
            "page_no": number,
            "page_count": 100,
            "sort": "date",
            "sort_mth": "asc",
            "last_reprt_at": "N",
        }
        if corp_code:
            params["corp_code"] = corp_code
        if corp_cls:
            params["corp_cls"] = corp_cls
        # Application-level maintenance errors also use HTTP 200.
        for attempt in range(3):
            try:
                payload = json.loads(self._get("list.json", params, attempts=1))
            except DartError as exc:
                if not exc.retryable or attempt == 2:
                    raise
                self._sleep(max(2**attempt + random.uniform(0, 1), exc.retry_after))
                continue
            except (ValueError, TypeError) as exc:
                raise DartError("invalid-json") from exc
            if not isinstance(payload, dict):
                raise DartError("invalid-page")
            status = payload.get("status")
            if status == "013":
                if number != 1:
                    raise DartError("page-disappeared", retryable=True)
                return Page([], 0)
            if status in {"800", "900"} and attempt < 2:
                self._sleep(2**attempt + random.uniform(0, 1))
                continue
            if status != "000":
                safe_code = (
                    status
                    if isinstance(status, str) and re.fullmatch(r"\d{3}", status)
                    else "invalid-status"
                )
                raise DartError(safe_code, retryable=status in {"800", "900"})
            try:
                page_no = int(payload["page_no"])
                total = int(payload["total_page"])
                items = payload["list"]
                if page_no != number or not 1 <= number <= total or not isinstance(items, list):
                    raise ValueError
                if not 1 <= len(items) <= 100:
                    raise ValueError
                received = datetime.now(UTC)
                documents = [
                    Document(Disclosure.model_validate(row), row, received) for row in items
                ]
                if any(d.item.rcept_dt != day for d in documents):
                    raise ValueError
                if corp_code and any(d.item.corp_code != corp_code for d in documents):
                    raise ValueError
                if corp_cls and any(d.raw.get("corp_cls") != corp_cls for d in documents):
                    raise ValueError
            except (ValueError, TypeError, KeyError) as exc:
                raise DartError("invalid-page") from exc
            return Page(documents, total)
        raise AssertionError("Unreachable")

    def corporations(self) -> list[dict]:
        data = self._get("corpCode.xml", {}, limit=15_000_000)
        try:
            with zipfile.ZipFile(io.BytesIO(data)) as archive:
                entries = archive.infolist()
                if len(entries) != 1 or entries[0].filename != "CORPCODE.xml":
                    raise ValueError
                if entries[0].file_size > 70_000_000:
                    raise ValueError
                with archive.open(entries[0]) as source:
                    xml = source.read(70_000_001)
            xml_text = xml.decode("utf-8-sig")
            if (
                len(xml) > 70_000_000
                or "\x00" in xml_text
                or "<!DOCTYPE" in xml_text.upper()
                or "<!ENTITY" in xml_text.upper()
            ):
                raise ValueError
            root = ElementTree.fromstring(xml_text)
            rows = []
            for item in root.findall("list"):
                code = item.findtext("corp_code", "").strip()
                stock = item.findtext("stock_code", "").strip()
                name = item.findtext("corp_name", "").strip()
                modified = item.findtext("modify_date", "").strip()
                if not re.fullmatch(r"\d{8}", code) or not name or len(name) > 300:
                    raise ValueError
                if stock and not re.fullmatch(r"[0-9A-Z]{6}", stock):
                    raise ValueError
                changed = datetime.strptime(modified, "%Y%m%d").date()
                rows.append(
                    {
                        "corp_code": code,
                        "stock_code": stock or None,
                        "name": name,
                        "modified": changed,
                    }
                )
            if not rows:
                raise ValueError
            return rows
        except (
            ValueError,
            KeyError,
            zipfile.BadZipFile,
            ElementTree.ParseError,
            RuntimeError,
        ) as exc:
            raise DartError("invalid-corporations") from exc
