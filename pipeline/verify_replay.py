"""Check a replay in an isolated test database against its source snapshot."""

import argparse
import os
import time
from datetime import timedelta
from pathlib import Path

import psycopg

from pipeline.nsw_reports import AEST
from pipeline.replay import load_snapshot


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("snapshot", type=Path)
    args = parser.parse_args()
    roster, readings, blanks = load_snapshot(args.snapshot)
    expected = {
        (reading.event_id, reading.station_id, reading.measured_at, reading.pm25_ug_m3)
        for reading in readings
    }
    first, last = readings[0].measured_at, readings[-1].measured_at
    deadline = time.monotonic() + 90
    with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as db:
        while time.monotonic() < deadline:
            [(count,)] = db.execute("SELECT count(*) FROM readings").fetchall()
            if count >= len(expected):
                break
            time.sleep(1)
        actual = set(db.execute(
            "SELECT event_id, station_id, measured_at, pm25_ug_m3 FROM readings"
        ))
        if actual != expected:
            raise RuntimeError(f"Stored observations differ: {len(expected - actual)} missing, "
                               f"{len(actual - expected)} unexpected")
        catalog = set(db.execute("SELECT station_id, station_name, region FROM nsw_stations"))
        if catalog != set(roster):
            raise RuntimeError("Station roster differs from the snapshot")
        [(rejected,)] = db.execute("SELECT count(*) FROM rejected_events").fetchall()
        if rejected:
            raise RuntimeError(f"Consumer rejected {rejected} events")
        coverage = db.execute(
            "SELECT count(*), sum(observations) FROM nsw_hourly_pm25(%s, %s)",
            (first, last),
        ).fetchone()
        slots = (int((last - first) / timedelta(hours=1)) + 1) * len(roster)
        if coverage != (slots, len(expected)):
            raise RuntimeError(f"Planner totals differ from the snapshot: {coverage}")
        planner_rows = set(db.execute(
            "SELECT station_id, hour_ending, pm25_ug_m3 FROM nsw_hourly_pm25(%s, %s) "
            "WHERE observations = 1",
            (first, last),
        ))
        if planner_rows != {(station, hour, value) for _, station, hour, value in expected}:
            raise RuntimeError("Planner observations differ from the snapshot")
        [(early,)] = db.execute(
            "SELECT count(*) FROM nsw_station_status(%s) WHERE status = 'No reading yet'",
            (first - timedelta(minutes=1),),
        ).fetchall()
        if early != len(roster):
            raise RuntimeError("Station status exposed observations from after its replay clock")
        status = list(db.execute(
            "SELECT status, count(*) FROM nsw_station_status(%s) GROUP BY status ORDER BY status",
            (last,),
        ))

    print(f"Verified {len(actual):,} observations from {len(roster)} stations and {rejected} rejections")
    print(f"Planner: {slots:,} station-hours, {slots - len(actual):,} missing "
          f"({blanks:,} blank cells in the source across all listed sites)")
    print(f"Operations at {last.astimezone(AEST).isoformat()}: {dict(status)}")
    print(f"Before the first source hour: {early} stations with no reading yet")


if __name__ == "__main__":
    main()
