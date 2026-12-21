CREATE TABLE IF NOT EXISTS nsw_stations (
    station_id text PRIMARY KEY,
    station_name text NOT NULL,
    region text NOT NULL
);

CREATE OR REPLACE FUNCTION nsw_station_status(
    as_of timestamptz,
    overdue_after interval DEFAULT interval '90 minutes'
)
RETURNS TABLE (
    station_id text, station_name text, region text, latest_hour_ending timestamptz,
    pm25_ug_m3 double precision, age_minutes integer, status text
)
LANGUAGE sql STABLE AS $$
    SELECT s.station_id, s.station_name, s.region, r.measured_at, r.pm25_ug_m3,
           floor(extract(epoch FROM (as_of - r.measured_at)) / 60)::integer,
           CASE WHEN r.measured_at IS NULL THEN 'No reading yet'
                WHEN as_of - r.measured_at > overdue_after THEN 'Overdue'
                ELSE 'Current' END
    FROM nsw_stations s
    LEFT JOIN LATERAL (
        SELECT measured_at, pm25_ug_m3
        FROM readings r
        WHERE r.station_id = s.station_id AND r.measured_at <= as_of
        ORDER BY measured_at DESC, event_id DESC
        LIMIT 1
    ) r ON true;
$$;

CREATE OR REPLACE FUNCTION nsw_hourly_pm25(
    first_hour_ending timestamptz,
    last_hour_ending timestamptz,
    selected_stations text[] DEFAULT NULL
)
RETURNS TABLE (
    station_id text, station_name text, region text, hour_ending timestamptz,
    pm25_ug_m3 double precision, observations integer
)
LANGUAGE sql STABLE AS $$
    SELECT s.station_id, s.station_name, s.region, h.hour_ending,
           r.pm25_ug_m3, CASE WHEN r.measured_at IS NULL THEN 0 ELSE 1 END
    FROM nsw_stations s
    CROSS JOIN generate_series(first_hour_ending, last_hour_ending, interval '1 hour')
        AS h(hour_ending)
    LEFT JOIN LATERAL (
        SELECT measured_at, pm25_ug_m3
        FROM readings r
        WHERE r.station_id = s.station_id AND r.measured_at = h.hour_ending
        ORDER BY event_id DESC
        LIMIT 1
    ) r ON true
    WHERE selected_stations IS NULL OR s.station_id = ANY(selected_stations);
$$;
