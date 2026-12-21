import json
import math
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import cast
from uuid import UUID

SCHEMA_VERSION = 1
STATION_ID = re.compile(r"[a-z0-9][a-z0-9-]{0,63}")


@dataclass(frozen=True)
class Reading:
    event_id: UUID
    station_id: str
    measured_at: datetime
    pm25_ug_m3: float

    def encode(self) -> bytes:
        return json.dumps(
            {
                "schema_version": SCHEMA_VERSION,
                "event_id": str(self.event_id),
                "station_id": self.station_id,
                "measured_at": self.measured_at.isoformat(),
                "pm25_ug_m3": self.pm25_ug_m3,
            },
            allow_nan=False,
        ).encode("utf-8")

    @classmethod
    def decode(cls, payload: bytes | None) -> "Reading":
        if payload is None:
            raise ValueError("missing event payload")
        decoded: object = json.loads(payload.decode("utf-8"))
        if not isinstance(decoded, dict):
            raise ValueError("event must be a JSON object")
        data = cast(dict[str, object], decoded)
        version = data.get("schema_version")
        if type(version) is not int or version != SCHEMA_VERSION:
            raise ValueError("unsupported schema version")
        station_id = data.get("station_id")
        if not isinstance(station_id, str) or not STATION_ID.fullmatch(station_id):
            raise ValueError("invalid station ID")
        try:
            raw_id = data["event_id"]
            raw_time = data["measured_at"]
            if not isinstance(raw_id, str) or not isinstance(raw_time, str):
                raise ValueError
            event_id = UUID(raw_id)
            measured_at = datetime.fromisoformat(raw_time)
            concentration = data["pm25_ug_m3"]
            if type(concentration) is not int and type(concentration) is not float:
                raise ValueError
            concentration = float(concentration)
            if (
                measured_at.tzinfo is None
                or not math.isfinite(concentration)
                or concentration < 0
            ):
                raise ValueError
            measured_at = measured_at.astimezone(UTC)
        except (
            AttributeError,
            KeyError,
            OverflowError,
            TypeError,
            ValueError,
        ) as error:
            raise ValueError(
                "invalid event ID, measurement time or PM2.5 concentration"
            ) from error
        return cls(event_id, station_id, measured_at, concentration)
