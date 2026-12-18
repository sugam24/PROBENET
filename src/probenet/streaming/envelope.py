"""Version 1 of the common RIPE Atlas Kafka contract."""

from datetime import datetime, timezone
from typing import Literal, Self
from uuid import UUID, uuid4

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

from probenet.contracts.atlas import AtlasPingResult
from probenet.contracts.identity import logical_event_key


class PingEnvelope(BaseModel):
    model_config = ConfigDict(extra="forbid")

    schema_version: Literal[1]
    delivery_id: UUID
    source_type: Literal["live", "backfill"]
    event_time: AwareDatetime
    received_at: AwareDatetime
    backfill_attempt_id: int | None = Field(default=None, gt=0)
    payload: AtlasPingResult

    @property
    def key(self) -> bytes:
        return ":".join(map(str, logical_event_key(self.payload))).encode("ascii")

    @model_validator(mode="after")
    def validate_provenance(self) -> Self:
        if (self.source_type == "backfill") != (self.backfill_attempt_id is not None):
            raise ValueError("Backfill provenance requires an attempt ID.")
        if self.event_time != datetime.fromtimestamp(
            self.payload.timestamp, timezone.utc
        ):
            raise ValueError("Envelope event time differs from the source event time.")
        return self


def make_envelope(source, ping, *, attempt_id=None) -> PingEnvelope:
    return PingEnvelope(
        schema_version=1,
        delivery_id=uuid4(),
        source_type="live" if attempt_id is None else "backfill",
        event_time=ping.event_time,
        received_at=ping.received_at,
        backfill_attempt_id=attempt_id,
        payload=source,
    )
