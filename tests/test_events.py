from datetime import UTC, datetime
from unittest import TestCase
from uuid import UUID

from pipeline.events import Reading


class ReadingTests(TestCase):
    def test_decode_normalizes_measurement_time_to_utc(self) -> None:
        payload = b"""{
            "schema_version": 1,
            "event_id": "adcb0aa7-038a-460f-8fc2-a8b78762ea0d",
            "station_id": "camden",
            "measured_at": "2026-11-24T15:00:00+10:00",
            "pm25_ug_m3": 23.3
        }"""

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
