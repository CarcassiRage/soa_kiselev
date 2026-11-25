CREATE VIEW IF NOT EXISTS cinema.unique_events AS
SELECT
    event_id,
    any(user_id) AS user_id,
    any(movie_id) AS movie_id,
    any(event_type) AS event_type,
    any(timestamp) AS timestamp,
    any(device_type) AS device_type,
    any(session_id) AS session_id,
    any(progress_seconds) AS progress_seconds
FROM cinema.events
GROUP BY event_id;

CREATE TABLE IF NOT EXISTS cinema.daily_metrics
(
    date Date,
    metric String,
    dimension String,
    value Nullable(Float64),
    computed_at DateTime64(6, 'UTC')
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(date)
ORDER BY (date, metric, dimension);

CREATE TABLE IF NOT EXISTS cinema.daily_metrics_stage AS cinema.daily_metrics;
