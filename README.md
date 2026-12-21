# Municipal air quality monitoring

Phase 2 replays NSW Air Quality hourly PM2.5 observations through Kafka into PostgreSQL. A Python producer normalizes each observation, and the existing consumer validates and stores it. The reporting queries and [interactive replay report](output/phase-2-replay.html) show the data that each user would read.

## What users read

| User | Question | Output and decision |
| --- | --- | --- |
| Station operations officer at shift handover | Which stations need an investigation? | The status table shows station, region, last hour ending, PM2.5 in µg/m³, reading age and status. It includes the expected roster before its first reading. The officer can review exceptions first and check the provider or instrument before escalating. |
| Environmental planner reviewing a past episode | When did PM2.5 peak, did a second station show a similar pattern, and how complete are the records? | The hourly query returns one row per selected station and hour, the published one-hour average, and an observation count of zero or one. The report compares two stations over a chosen date range and exposes peak values, missing hours and the underlying table. |

Readings store the **end of the measurement hour** in UTC. The report displays fixed AEST (UTC+10) to match NSW’s published data. Operations evaluates freshness at a supplied point in replay time, with a 90-minute threshold for an hourly source. The planner’s first and last hour endings are inclusive. A missing reading remains null and creates a chart gap. A measured zero remains zero.

## Reproduce the NSW replay

Use Docker Compose v2 or a compatible Compose provider. Run from the repository root with the included source snapshot. The distinct Compose project keeps this replay's Kafka and PostgreSQL volumes separate from other runs.

```sh
docker compose -p task2-nsw up -d consumer
docker compose -p task2-nsw run --rm --no-deps --build replay
docker compose -p task2-nsw run --rm --no-deps replay python -m pipeline.verify_replay /data/nsw-pm25.csv
docker compose -p task2-nsw run --rm -T --no-deps replay python -m pipeline.report 2026-12-08T01:00 2026-12-15T00:00 > output/phase-2-replay.html
```

The checked-in report opens directly in a browser and contains the PostgreSQL query results. To inspect the SQL outputs directly, connect with `docker compose -p task2-nsw exec postgres psql -U pipeline -d air_quality` and run the following.

```sql
SET TIME ZONE INTERVAL '+10:00';

SELECT * FROM nsw_station_status('2026-12-15 00:00+10')
WHERE status <> 'Current'
ORDER BY age_minutes DESC NULLS LAST;

SELECT station_name, hour_ending, pm25_ug_m3, observations
FROM nsw_hourly_pm25(
    '2026-12-10 01:00+10', '2026-12-11 00:00+10',
    ARRAY['nsw-sydney-south-west-camden', 'nsw-upper-hunter-camberwell']
)
ORDER BY hour_ending, station_name;
```

For an existing PostgreSQL volume created before Phase 2, apply the additive reporting schema once with `docker compose -p task2-nsw exec -T postgres psql -v ON_ERROR_STOP=1 -U pipeline -d air_quality -f /sql/nsw.sql`. Use `docker compose -p task2-nsw down` to stop the replay stack and retain its data.

## Dataset and verification

The [source snapshot](data/nsw-pm25.csv) covers the 168 hours from 1 am on 8 December through midnight at the end of 14 December 2026 AEST. It comes from the NSW Air Quality network's [hourly concentration reports](https://airquality.environment.nsw.gov.au/aquisnetnswphp/getPage.php?date=20261214170000&reportid=2). The public API returned HTTP 403 from the test connection. The prototype therefore uses the agency’s public concentration reports, which publish one-hour PM2.5 averages to one decimal place. To obtain the same date range again, run `python -m pipeline.nsw_reports 2026-12-08T01:00 168 data/nsw-pm25.csv`. The snapshot keeps the reported values and blanks, converts timestamps to UTC, and carries station and region labels.

Each report listed 55 sites. In this period 45 sites supplied PM2.5 at least once and form the replay roster. Ten sites had no PM2.5 value across the entire week, so the snapshot alone cannot establish whether they were expected to report. Within the roster, 304 of 7,560 station-hours were missing. Across all 55 listed sites, 1,984 source cells were blank.

The integration test matched all **7,256** stored Kafka observations to the source by event ID, station, timestamp and value, with **zero** rejected events. Kafka committed all messages across three partitions. Replaying the same snapshot a second time left the row count unchanged. The operations query returned 45 stations with no reading just before the replay began. At the final hour it returned 44 current stations and one overdue station. Camberwell last reported 8.2 µg/m³ at 15:00 AEST on 14 December, nine hours before that snapshot. In the planner view, Camden peaked at 131.8 µg/m³ at 17:00 AEST on 10 December.

Source attribution © State of New South Wales, Climate and Atmospheric Science Branch, Department of Planning, Industry and Environment. [CC BY 4.0 and the source data disclaimer](https://www.airquality.nsw.gov.au/data-licence-statement).

## Expected deployment

An hourly poller would fetch the [NSW Air Quality API](https://www.airquality.nsw.gov.au/air-quality-data-services/air-quality-api), use the provider’s station IDs and parameter metadata, and maintain the roster of stations expected to report PM2.5. It would publish normalized observations to Kafka using the same event contract. PostgreSQL would expose the same two queries. Production operations would evaluate freshness against the current time. The current replay publishes the source snapshot as a batch, retains the original measurement times, and uses the last hour as the report’s clock.

The December integration test covers one network-wide week of real data on this local, single-broker setup. The replay derives station IDs from report labels and treats snapshots as immutable. Supporting revised source values and station history would require a correction policy and stable provider IDs.

## November 2026 replay

The [November snapshot](data/nsw-pm25-2026-11.csv) contains 720 [hourly concentration reports](https://airquality.environment.nsw.gov.au/aquisnetnswphp/getPage.php?date=20261124150000&reportid=2). The first hour ends at 01:00 AEST on 1 November and the last ends at 00:00 AEST on 1 December. Each report lists 55 sites, and 45 supplied at least one PM2.5 value. Those 45 sites have 31,264 observations and 1,136 missing station-hours. The ten sites with no PM2.5 values are outside the replay roster because the concentration reports do not establish which of them were expected to report PM2.5.

Use a separate Compose project so that the earlier December replay stays intact. The checked-in CSV is the frozen input. To recreate the extraction from the source, run `python -m pipeline.nsw_reports 2026-11-01T01:00 720 data/nsw-pm25-2026-11.csv`. NSW may revise historical readings.

```sh
docker compose -p task2-nsw-nov2026 up -d --scale consumer=3 consumer
docker compose -p task2-nsw-nov2026 run --rm --no-deps --build replay python -m pipeline.replay /data/nsw-pm25-2026-11.csv
docker compose -p task2-nsw-nov2026 exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group pm25-postgres
```

Once lag reaches zero for all three partitions, verify the database and regenerate the report. Run the replay command again, wait for zero lag, and run the verifier again to check idempotence.

```sh
docker compose -p task2-nsw-nov2026 run --rm --no-deps replay python -m pipeline.verify_replay /data/nsw-pm25-2026-11.csv
docker compose -p task2-nsw-nov2026 run --rm -T --no-deps replay python -m pipeline.report 2026-11-01T01:00 2026-12-01T00:00 > output/phase-2-replay-november-2026.html
```

In the [monthly interactive report](output/phase-2-replay-november-2026.html), choose **All stations** to inspect the 45 latest readings. For the planning example, select Camden and Camberwell and narrow the range to 24 November around 15:00 AEST.

The [verification transcript](output/phase-2-replay-november-2026-verification.txt) records the local run using Podman, one Kafka broker, one PostgreSQL instance and up to three replicas of the existing consumer. Kafka committed all 31,264 observations across three partitions. PostgreSQL matched the source by event ID, station, timestamp and concentration, with zero rejected events. At month end all 45 stations were current, and before the first source hour all 45 had no reading yet. The operations query took 0.377 ms and the two-station, full-month planner query took 3.580 ms in one local `EXPLAIN ANALYZE` execution each. These times are PostgreSQL execution times.

The isolated Podman VM stopped responding during the initial ingestion. After restart and recovery from retained Kafka data, the consumer replicas completed the run. The interruption makes this run unsuitable as a clean first-ingest throughput measurement. On the second pass, Kafka acknowledged and committed all 31,264 duplicate messages, and the PostgreSQL verifier still found exactly 31,264 rows and zero rejections. Confirming zero consumer lag took about 98 seconds from launching that duplicate replay, including the polling delay.

## Run the simulator locally

The simulator supports the original five-second demonstration and outage exercises. Run these commands from the repository root.

```sh
docker compose up --build -d
docker compose logs --tail 12 producer consumer
docker compose exec -T postgres psql -X -v ON_ERROR_STOP=1 -U pipeline -d air_quality -f /sql/queries.sql
```

Allow a few seconds for the first readings. The first query shows one row per observed station and flags readings older than 30 seconds. The second shows hourly averages for the latest 24 UTC hours, including the current partial hour. Empty hours have zero samples and a null average.

Use `docker compose down` to stop the stack. The Kafka and PostgreSQL named volumes retain the data between runs.

## Event format and recovery

Each JSON event has a schema version, a UUID, a station ID, a timezone-aware measurement timestamp and a PM2.5 concentration in micrograms per cubic metre. The simulator emits one event per station every five seconds during normal operation and uses the station ID as the Kafka key. The sample values are generated with a seeded pseudorandom generator.

Kafka retains records for one day in a topic with three partitions. The consumer commits each offset after PostgreSQL commits the write. During a temporary database outage it reconnects and resumes from the group's committed offsets. If it replays a reading whose database write already succeeded, the event ID primary key prevents a second row. Invalid events go to `rejected_events` with their original payload and Kafka position before their offsets are committed.

This local setup uses a single broker and a single database instance. Recovery depends on the broker and its retained data surviving. The simulator holds the in-flight event in memory while retrying delivery.

## Try the failure scenarios

**Database outage.** Run `docker compose stop postgres`, leave it stopped for two minutes and watch `docker compose logs -f producer` in a second terminal. Note a few event IDs acknowledged by Kafka during the outage. Run `docker compose start postgres`. When the consumer reconnects, look up the noted IDs in `readings` and confirm one row per ID.

**Station gap.** Stop the regular producer, then run a one-off producer with station 03 paused.

```sh
docker compose stop producer
docker compose run --rm --no-deps -e PAUSED_STATION_ID=station-03 producer
```

After 30 seconds, rerun the SQL queries from a second terminal. Station 03 should be stale while the other stations are current. Stop the one-off producer with Ctrl+C and use `docker compose start producer` to resume all three stations.
