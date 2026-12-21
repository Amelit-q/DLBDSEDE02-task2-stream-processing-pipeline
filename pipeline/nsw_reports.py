"""Download a replay input from NSW Air Quality hourly concentration reports"""

import argparse
import csv
import re
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta, timezone
from html.parser import HTMLParser
from pathlib import Path
from urllib.error import URLError
from urllib.request import Request, urlopen

AEST = timezone(timedelta(hours=10), "AEST")
REPORT = "https://airquality.environment.nsw.gov.au/aquisnetnswphp/getPage.php"

Cell = tuple[str | None, list[str], str]
StationReading = tuple[str, str, str]


class Report(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.hour_tag: str | None = None
        self.cell: Cell | None = None
        self.row: list[Cell] = []
        self.region: str | None = None
        self.stations: list[StationReading] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        attributes = dict(attrs)
        if tag == "tr":
            self.row = []
        if tag == "td":
            self.cell = (attributes.get("class"), [], attributes.get("onmouseover") or "")
        if tag == "a" and self.cell and self.cell[0] == "date":
            match = re.search(r"date=(\d{14})&load=previous", attributes.get("href") or "")
            if match:
                self.hour_tag = match[1]

    def handle_data(self, data: str) -> None:
        if self.cell is not None:
            self.cell[1].append(data)

    def handle_endtag(self, tag: str) -> None:
        if tag == "td" and self.cell is not None:
            self.row.append(self.cell)
            self.cell = None
        if tag == "tr":
            cells = {kind: "".join(parts).strip() for kind, parts, _ in self.row}
            if "region" in cells:
                self.region = cells["region"]
            if "site" in cells:
                site_index = next(i for i, cell in enumerate(self.row) if cell[0] == "site")
                _, parts, action = self.row[site_index + 9]
                value = "".join(parts).strip()
                if value and not action.startswith("showHealthAlert('8_"):
                    raise ValueError("Unexpected PM2.5 column in NSW concentration report")
                if not self.region:
                    raise ValueError("Region missing from NSW concentration report")
                self.stations.append((self.region, cells["site"], value))
            self.row = []


def download_hour(hour: datetime) -> tuple[datetime, list[StationReading]]:
    hour_tag = hour.strftime("%Y%m%d%H%M%S")
    url = f"{REPORT}?date={hour_tag}&reportid=2"
    report: Report | None = None
    for attempt in range(3):
        try:
            request = Request(url, headers={"User-Agent": "Mozilla/5.0"})
            with urlopen(request, timeout=25) as response:
                report = Report()
                report.feed(response.read().decode("utf-8", errors="replace"))
            break
        except (URLError, TimeoutError):
            if attempt == 2:
                raise
            time.sleep(2**attempt)
    if report is None or report.hour_tag != hour_tag or not report.stations:
        raise ValueError(f"Report does not contain the requested hour: {url}")
    return hour, report.stations


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("first_hour", help="First hour ending in fixed AEST (YYYY-MM-DDTHH:00)")
    parser.add_argument("hours", type=int)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    first = datetime.fromisoformat(args.first_hour)
    if first.tzinfo or first.minute or first.second or first.microsecond or args.hours < 1:
        parser.error("Supply a whole AEST hour without a timezone and a positive hour count")
    hours = [first.replace(tzinfo=AEST) + timedelta(hours=i) for i in range(args.hours)]
    with ThreadPoolExecutor(max_workers=4) as pool:
        reports = list(pool.map(download_hour, hours))

    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("w", encoding="utf-8", newline="") as output:
        writer = csv.writer(output, lineterminator="\n")
        writer.writerow(("measured_at", "region", "station_name", "pm25_ug_m3"))
        for hour, stations in reports:
            for region, name, concentration in stations:
                writer.writerow((hour.astimezone(UTC).isoformat(), region, name, concentration))
    print(f"Downloaded {len(reports)} hourly reports to {args.output}")


if __name__ == "__main__":
    main()
