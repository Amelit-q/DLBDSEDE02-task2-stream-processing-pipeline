"""Replay normalized NSW hourly observations through the standard Kafka topic"""

import argparse
import csv
import math
import os
import re
from datetime import UTC, datetime
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

import psycopg
from confluent_kafka import KafkaError, KafkaException, Message, Producer

from pipeline.events import STATION_ID, Reading


def load_snapshot(path: Path) -> tuple[list[tuple[str, str, str]], list[Reading], int]:
    stations: dict[str, tuple[str, str]] = {}
    readings: dict[tuple[datetime, str], Reading] = {}
    blanks = 0
    with path.open(encoding="utf-8-sig", newline="") as source:
        for row in csv.DictReader(source):
            name, region = row["station_name"].strip(), row["region"].strip()
            slug = re.sub(r"[^a-z0-9]+", "-", f"{region}-{name}".lower()).strip("-")
            station_id = f"nsw-{slug}"
            if not name or not region or not STATION_ID.fullmatch(station_id):
                raise ValueError(f"Invalid station identity: {region!r}, {name!r}")
            if station_id in stations and stations[station_id] != (name, region):
                raise ValueError(f"Station identity collision: {station_id}")
            stations[station_id] = (name, region)
            measured_at = datetime.fromisoformat(row["measured_at"])
            if measured_at.tzinfo is None or any(
                (measured_at.minute, measured_at.second, measured_at.microsecond)
            ):
                raise ValueError(f"Invalid hour ending: {row['measured_at']!r}")
            measured_at = measured_at.astimezone(UTC)
            value = row["pm25_ug_m3"].strip()
            if not value:
                blanks += 1
                continue
            concentration = float(value)
            if not math.isfinite(concentration) or concentration < 0:
                raise ValueError(f"Invalid PM2.5 concentration: {value!r}")
            key = (measured_at, station_id)
            if key in readings and readings[key].pm25_ug_m3 != concentration:
                raise ValueError(f"Conflicting concentrations for {key}")
            event_id = uuid5(NAMESPACE_URL, f"nsw-air-quality/pm25/{station_id}/{measured_at.isoformat()}")
            readings[key] = Reading(event_id, station_id, measured_at, concentration)

    if not readings:
        raise ValueError("Snapshot contains no PM2.5 readings")
    reporting_ids = {station_id for _, station_id in readings}
    roster = [(station_id, *stations[station_id]) for station_id in sorted(reporting_ids)]
    return roster, [readings[key] for key in sorted(readings)], blanks


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("snapshot", type=Path)
    args = parser.parse_args()
    roster, readings, blanks = load_snapshot(args.snapshot)
    with psycopg.connect(os.environ["DATABASE_URL"]) as connection:
        with connection.cursor() as cursor:
            cursor.executemany(
                """
                INSERT INTO nsw_stations (station_id, station_name, region)
                VALUES (%s, %s, %s)
                ON CONFLICT (station_id) DO UPDATE
                SET station_name = excluded.station_name, region = excluded.region
                """,
                roster,
            )

    producer = Producer(
        {
            "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
            "enable.idempotence": True,
            "message.timeout.ms": 30000,
        }
    )
    topic = os.environ["KAFKA_TOPIC"]
    received = 0
    errors: list[KafkaError] = []

    def delivered(error: KafkaError | None, _message: Message) -> None:
        nonlocal received
        if error is None:
            received += 1
        else:
            errors.append(error)

    for reading in readings:
        while True:
            try:
                producer.produce(
                    topic, key=reading.station_id.encode("ascii"),
                    value=reading.encode(), on_delivery=delivered,
                )
                break
            except BufferError:
                producer.poll(0.5)
                if errors:
                    raise KafkaException(errors[0])
        producer.poll(0)
    pending = producer.flush(35)
    if errors:
        raise KafkaException(errors[0])
    if pending or received != len(readings):
        raise RuntimeError(f"Kafka acknowledged {received} of {len(readings)} readings")
    print(f"Kafka acknowledged {received:,} readings from {len(roster)} stations")
    print(f"Source report blank PM2.5 cells skipped: {blanks:,}")


if __name__ == "__main__":
    main()
