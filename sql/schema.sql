CREATE TABLE readings (
    event_id uuid PRIMARY KEY,
    station_id text NOT NULL,
    measured_at timestamptz NOT NULL,
    pm25_ug_m3 double precision NOT NULL
        CHECK (pm25_ug_m3 >= 0 AND pm25_ug_m3 < 'Infinity'::double precision),
    schema_version smallint NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX readings_station_time_idx ON readings (station_id, measured_at DESC, event_id DESC);

CREATE TABLE rejected_events (
    topic text NOT NULL,
    partition_id integer NOT NULL,
    kafka_offset bigint NOT NULL,
    payload bytea,
    reason text NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (topic, partition_id, kafka_offset)
);
