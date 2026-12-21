"""Render an offline prototype from the PostgreSQL user-facing queries"""

import argparse
import json
import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

import psycopg
from psycopg.rows import DictRow, dict_row

from pipeline.nsw_reports import AEST


def hour(value: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError(str(error)) from error
    if parsed.tzinfo or any((parsed.minute, parsed.second, parsed.microsecond)):
        raise argparse.ArgumentTypeError("Enter an AEST hour such as 2026-12-08T01:00")
    return parsed.replace(tzinfo=AEST)


def format_datetime(value: object) -> str:
    if not isinstance(value, datetime):
        raise TypeError(f"Cannot serialize {type(value).__name__} in report data")
    return value.astimezone(AEST).isoformat(timespec="minutes")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("first_hour", type=hour)
    parser.add_argument("last_hour", type=hour)
    args = parser.parse_args()
    first_hour: datetime = args.first_hour
    last_hour: datetime = args.last_hour
    if first_hour >= last_hour:
        parser.error("The first hour must precede the last hour")
    with psycopg.Connection[DictRow].connect(
        os.environ["DATABASE_URL"], row_factory=dict_row
    ) as db:
        status = db.execute(
            """
            SELECT * FROM nsw_station_status(%s)
            ORDER BY CASE status WHEN 'Overdue' THEN 0 WHEN 'No reading yet' THEN 1 ELSE 2 END,
                     age_minutes DESC NULLS LAST, station_name
            """,
            (last_hour,),
        ).fetchall()
        observations = db.execute(
            """
            SELECT station_id, hour_ending, pm25_ug_m3
            FROM nsw_hourly_pm25(%s, %s)
            ORDER BY station_id, hour_ending
            """,
            (first_hour, last_hour),
        ).fetchall()
    if not any(row["pm25_ug_m3"] is not None for row in observations):
        parser.error("No replay observations in this range")
    by_station: dict[str, list[float | None]] = {row["station_id"]: [] for row in status}
    for row in observations:
        by_station[row["station_id"]].append(row["pm25_ug_m3"])
    hours = int((last_hour - first_hour) / timedelta(hours=1)) + 1
    data = {
        "hours": [
            (first_hour + i * timedelta(hours=1)).isoformat(timespec="minutes")
            for i in range(hours)
        ],
        "stations": status,
        "readings": by_station,
    }
    template = Path(__file__).with_name("report.html").read_text(encoding="utf-8")
    payload = json.dumps(
        data, separators=(",", ":"), allow_nan=False,
        default=format_datetime,
    ).replace("<", "\\u003c")
    sys.stdout.buffer.write(template.replace("REPORT_DATA", payload).encode("utf-8"))


if __name__ == "__main__":
    main()
