import json
from datetime import UTC, datetime
from unittest import TestCase
from uuid import UUID

from pipeline.events import Reading

VALID_EVENT = {
    "schema_version": 1,
    "event_id": "adcb0aa7-038a-460f-8fc2-a8b78762ea0d",
    "station_id": "camden",
    "measured_at": "2026-11-24T15:00:00+10:00",
    "pm25_ug_m3": 23.3,
}


class ReadingTests(TestCase):
    def test_decode_normalizes_measurement_time_to_utc(self) -> None:
        payload = json.dumps(VALID_EVENT).encode("utf-8")

        reading = Reading.decode(payload)

        self.assertEqual(
            reading,
            Reading(
                event_id=UUID("adcb0aa7-038a-460f-8fc2-a8b78762ea0d"),
                station_id="camden",
                measured_at=datetime(2026, 11, 24, 5, tzinfo=UTC),
                pm25_ug_m3=23.3,
            ),
        )
        self.assertIs(reading.measured_at.tzinfo, UTC)

    def test_decode_rejects_unsupported_schema_version(self) -> None:
        payload = json.dumps(dict(VALID_EVENT, schema_version=2)).encode("utf-8")

        with self.assertRaisesRegex(ValueError, "unsupported schema version"):
            Reading.decode(payload)

    def test_decode_rejects_negative_pm25_concentration(self) -> None:
        payload = json.dumps(dict(VALID_EVENT, pm25_ug_m3=-0.1)).encode("utf-8")

        with self.assertRaises(ValueError):
            Reading.decode(payload)
