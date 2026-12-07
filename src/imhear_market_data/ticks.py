"""Versioned KRX trade boundary and deterministic replay identity."""

import hashlib
import json
from datetime import UTC, datetime
from decimal import Decimal
from typing import Literal
from zoneinfo import ZoneInfo

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from pydantic.alias_generators import to_camel

from imhear_market_data.settings import DATASET_PATTERN, tick_source


class Tick(BaseModel):
    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True, extra="forbid")

    schema_version: Literal[1] = 1
    dataset: str = Field(pattern=DATASET_PATTERN)
    market: Literal["KRX"] = "KRX"
    symbol: str = Field(pattern=r"^[0-9]{6}$")
    event_time: datetime
    received_at: datetime
    price: Decimal = Field(gt=0, le=Decimal("999999999999"), decimal_places=0)
    volume: int = Field(gt=0, le=10**12, strict=True)
    cumulative_volume: int = Field(gt=0, le=10**15, strict=True)
    raw_fields: tuple[str, ...] = ()

    @field_validator("event_time", "received_at")
    @classmethod
    def aware_time(cls, value):
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("Timezone is required")
        return value.astimezone(UTC)

    @model_validator(mode="after")
    def validate_volume(self):
        if self.volume > self.cumulative_volume:
            raise ValueError("Trade volume exceeds cumulative volume")
        return self

    @property
    def event_id(self) -> str:
        identity = [
            self.dataset,
            self.market,
            self.symbol,
            self.event_time.isoformat(),
            self.cumulative_volume,
        ]
        return hashlib.sha256(json.dumps(identity).encode()).hexdigest()

    @property
    def fingerprint(self) -> str:
        content = self.model_dump(mode="json", exclude={"received_at"})
        return hashlib.sha256(json.dumps(content, sort_keys=True).encode()).hexdigest()

    @property
    def minute(self) -> datetime:
        return self.event_time.replace(second=0, microsecond=0, tzinfo=None)

    def wire(self) -> bytes:
        payload = self.model_dump(mode="json", by_alias=True)
        payload["eventId"] = self.event_id
        return json.dumps(payload).encode()

    @classmethod
    def from_wire(cls, value: bytes):
        if len(value) > 1024 * 1024:
            raise ValueError("Trade message too large")
        payload = json.loads(value)
        event_id = payload.pop("eventId")
        trade = cls.model_validate(payload)
        if event_id != trade.event_id:
            raise ValueError("Trade ID does not match source identity")
        return trade


def parse_frame(frame: str, dataset: str, received_at: datetime) -> list[Tick]:
    if tick_source(dataset) != "kis-ticks":
        raise ValueError("KIS frame requires KIS dataset")
    if len(frame) > 1024 * 1024:
        raise ValueError("Frame too large")
    prefix, tr_id, count_text, payload = frame.split("|", 3)
    count = int(count_text)
    if prefix != "0" or tr_id != "H0STCNT0" or not 1 <= count <= 100:
        raise ValueError("Unsupported frame")
    values = payload.split("^")
    width, remainder = divmod(len(values), count)
    if remainder or width not in (46, 47):
        raise ValueError("Unexpected KRX field count")
    result = []
    for start in range(0, len(values), width):
        fields = values[start : start + width]
        when = datetime.strptime(fields[33] + fields[1], "%Y%m%d%H%M%S")
        result.append(
            Tick(
                dataset=dataset,
                symbol=fields[0],
                event_time=when.replace(tzinfo=ZoneInfo("Asia/Seoul")),
                received_at=received_at,
                price=fields[2],
                volume=int(fields[12]),
                cumulative_volume=int(fields[13]),
                raw_fields=tuple(fields),
            )
        )
    return result
