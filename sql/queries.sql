SET TIME ZONE 'UTC';

-- Latest reading and freshness for each station seen so far.
SELECT DISTINCT ON (station_id)
       station_id, measured_at, pm25_ug_m3,
       measured_at < now() - interval '30 seconds' AS stale
FROM readings
ORDER BY station_id, measured_at DESC, event_id DESC;

-- 24 hourly buckets including the current partial hour. Empty buckets have a NULL average.
WITH hours AS (
    SELECT generate_series(date_trunc('hour', now()) - interval '23 hours',
                           date_trunc('hour', now()), interval '1 hour') AS hour
),
stations AS (
    SELECT DISTINCT station_id FROM readings
),
hourly_readings AS (
    SELECT station_id, date_trunc('hour', measured_at) AS hour,
           avg(pm25_ug_m3) AS average_pm25_ug_m3, count(*) AS samples
    FROM readings
    WHERE measured_at >= (SELECT min(hour) FROM hours)
    GROUP BY station_id, date_trunc('hour', measured_at)
)
SELECT stations.station_id, hours.hour, hourly_readings.average_pm25_ug_m3,
       coalesce(hourly_readings.samples, 0) AS samples
FROM stations CROSS JOIN hours
LEFT JOIN hourly_readings USING (station_id, hour)
ORDER BY stations.station_id, hours.hour DESC;
