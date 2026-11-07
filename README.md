# Municipal air quality monitoring

Three simulated monitoring stations publish PM2.5 readings to Kafka. A Python consumer validates the readings and writes them to PostgreSQL. Operations staff can check the latest reading and its freshness at each station. Environmental planners can compare hourly averages and see which hours have no samples.

## Run locally

With Docker Compose v2, run these commands from the repository root.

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
