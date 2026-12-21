# Municipal air quality monitoring

This project streams PM2.5 readings through Kafka into PostgreSQL. The [simulator](#run-the-simulator-locally) starts streaming generated readings as soon as the stack comes up. The [November NSW replay](#november-2026-replay) uses the included historical CSV and reproduces the results in the Phase 2 write-up.

## Run the simulator locally

Use Docker with Compose, or Podman with a compatible Compose provider. On Windows, start the Podman machine with `podman machine start` and check the provider with `podman compose version`. To use Podman, replace `docker compose` with `podman compose` throughout this README. Run all Compose commands from the cloned repository directory.

```sh
git clone https://github.com/Amelit-q/DLBDSEDE02-task2-stream-processing-pipeline.git
cd DLBDSEDE02-task2-stream-processing-pipeline
docker compose up --build -d
docker compose ps
```

Compose starts Kafka, creates the topic, and initializes PostgreSQL. The simulator then generates one reading every five seconds for each of three virtual stations. The consumer writes the readings to PostgreSQL automatically. After a few seconds, check the logs and query the database.

```sh
docker compose logs --tail 12 producer consumer
docker compose exec -T postgres psql -X -v ON_ERROR_STOP=1 -U pipeline -d air_quality -f /sql/queries.sql
```

Expect a latest reading for each of the three stations. The first query flags readings older than 30 seconds. The second shows hourly averages for the latest 24 UTC hours, including the current partial hour. Empty hours have zero samples and a null average.

Use `docker compose down` to stop the simulator and retain its Kafka and PostgreSQL data.

## November 2026 replay

The Phase 2 write-up uses 720 NSW hourly reports, from 01:00 AEST on 1 November through 00:00 AEST on 1 December. Each report lists 55 sites, and 45 supplied PM2.5 readings during the month. Use the checked-in snapshot for reproducibility because NSW can revise the source reports. [November CSV](data/nsw-pm25-2026-11.csv) · [NSW hourly reports](https://airquality.environment.nsw.gov.au/aquisnetnswphp/getPage.php?date=20261124150000&reportid=2) 

### Start the replay and wait for Kafka to drain

Run these commands after cloning, using the Compose setup above. The project `task2-nsw-nov2026` gives the November run its own Kafka and PostgreSQL volumes. For a fresh database after a previous November run, use a new project name consistently in all the commands. The first command starts Kafka, PostgreSQL and three consumers for the topic's three partitions. The second publishes the CSV to Kafka.

```sh
docker compose -p task2-nsw-nov2026 up --build -d --scale consumer=3 consumer
docker compose -p task2-nsw-nov2026 run --rm --no-deps --build replay python -m pipeline.replay /data/nsw-pm25-2026-11.csv
```

Kafka should acknowledge 31,264 readings from 45 stations. Rerun the following command until `LAG` is `0` on all three partitions.

```sh
docker compose -p task2-nsw-nov2026 exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group pm25-postgres
```

### Verify the Phase 2 results

```sh
docker compose -p task2-nsw-nov2026 run --rm --no-deps replay python -m pipeline.verify_replay /data/nsw-pm25-2026-11.csv
```

- **Stored readings.** 31,264 observations from 45 stations, with zero rejected events. The verifier compares event ID, station, timestamp and concentration against the CSV.
- **Planner view.** 32,400 station-hours, with 1,136 missing readings shown as gaps.
- **Operations view.** 45 stations with current readings at 00:00 AEST on 1 December. Before the first source hour, all 45 have no reading yet.

To verify that replaying the same data leaves the row count unchanged, run the CSV replay command again, wait for zero lag on all three partitions, and rerun the verifier. It should still find exactly 31,264 rows and zero rejections.

### Open or regenerate the monthly report

Open the [checked-in monthly report](output/phase-2-replay-november-2026.html) in a browser, or regenerate it from your replay database. This command writes a separate HTML file. For the redirection command on Windows, use PowerShell 7.4 or later, Git Bash, or Command Prompt.

```sh
docker compose -p task2-nsw-nov2026 run --rm -T --no-deps replay python -m pipeline.report 2026-11-01T01:00 2026-12-01T00:00 > output/november-replay-local.html
```

Choose **All stations** to see the 45 latest readings. For the planner example in the write-up, select Camden and Camberwell and narrow the range around 15:00 AEST on 24 November. At that hour, Camden reported 23.3 µg/m³ and Camberwell reported 5.2 µg/m³.

Use `docker compose -p task2-nsw-nov2026 down` to stop the November stack and retain its data. The [verification transcript](output/phase-2-replay-november-2026-verification.txt) records the original Podman run, the duplicate replay, and local PostgreSQL query timings. The Podman VM restarted during the original ingestion, so the transcript does not provide a clean first-ingest throughput measurement.

## What users read

| User | Question | Output and decision |
| --- | --- | --- |
| Station operations officer at shift handover | Which stations need an investigation? | The status table shows station, region, last hour ending, PM2.5 in µg/m³, reading age and status. It includes the expected roster before its first reading. The officer can review exceptions first and check the provider or instrument before escalating. |
| Environmental planner reviewing a past episode | When did PM2.5 peak, did a second station show a similar pattern, and how complete are the records? | The hourly query returns one row per selected station and hour, the published one-hour average, and an observation count of zero or one. The report compares two stations over a chosen date range and exposes peak values, missing hours and the underlying table. |

Readings store the **end of the measurement hour** in UTC. The report displays fixed AEST (UTC+10) to match NSW’s published data. Operations evaluates freshness at a supplied point in replay time, with a 90-minute threshold for an hourly source. The planner’s first and last hour endings are inclusive. A missing reading remains null and creates a chart gap. A measured zero remains zero.

## Reproduce the December NSW replay

This additional example uses the included December week. The distinct Compose project keeps this replay's Kafka and PostgreSQL volumes separate from the November run and simulator.

```sh
docker compose -p task2-nsw up -d consumer
docker compose -p task2-nsw run --rm --no-deps --build replay
docker compose -p task2-nsw run --rm --no-deps replay python -m pipeline.verify_replay /data/nsw-pm25.csv
docker compose -p task2-nsw run --rm -T --no-deps replay python -m pipeline.report 2026-12-08T01:00 2026-12-15T00:00 > output/phase-2-replay.html
```

The [checked-in December report](output/phase-2-replay.html) opens directly in a browser and contains the PostgreSQL query results. To inspect the SQL outputs directly, connect with `docker compose -p task2-nsw exec postgres psql -U pipeline -d air_quality` and run the following.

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
