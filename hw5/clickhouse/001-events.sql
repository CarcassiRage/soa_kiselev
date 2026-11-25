CREATE DATABASE IF NOT EXISTS cinema;

CREATE TABLE IF NOT EXISTS cinema.events
(
    event_id UUID,
    user_id String,
    movie_id String,
    event_type Enum8(
        'EVENT_TYPE_UNSPECIFIED' = 0,
        'VIEW_STARTED' = 1, 'VIEW_FINISHED' = 2, 'VIEW_PAUSED' = 3,
        'VIEW_RESUMED' = 4, 'LIKED' = 5, 'SEARCHED' = 6
    ),
    timestamp DateTime64(9, 'UTC'),
    device_type Enum8(
        'DEVICE_TYPE_UNSPECIFIED' = 0,
        'MOBILE' = 1, 'DESKTOP' = 2, 'TV' = 3, 'TABLET' = 4
    ),
    session_id String,
    progress_seconds Nullable(Int32)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(timestamp)
ORDER BY (toDate(timestamp), event_type, movie_id, user_id, timestamp, event_id);

CREATE TABLE IF NOT EXISTS cinema.kafka_events
(
    event_id UUID,
    user_id String,
    movie_id String,
    event_type Enum8(
        'EVENT_TYPE_UNSPECIFIED' = 0,
        'VIEW_STARTED' = 1, 'VIEW_FINISHED' = 2, 'VIEW_PAUSED' = 3,
        'VIEW_RESUMED' = 4, 'LIKED' = 5, 'SEARCHED' = 6
    ),
    timestamp Tuple(seconds Int64, nanos Int32),
    device_type Enum8(
        'DEVICE_TYPE_UNSPECIFIED' = 0,
        'MOBILE' = 1, 'DESKTOP' = 2, 'TV' = 3, 'TABLET' = 4
    ),
    session_id String,
    progress_seconds Nullable(Int32)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:29092,kafka-2:29092,kafka-3:29092',
    kafka_topic_list = 'movie-events',
    kafka_group_name = 'clickhouse-movie-events',
    kafka_format = 'ProtobufSingle',
    kafka_schema = 'movie_event.proto:MovieEvent',
    kafka_num_consumers = 1,
    kafka_flush_interval_ms = 1000;

CREATE MATERIALIZED VIEW IF NOT EXISTS cinema.events_ingest
TO cinema.events
AS SELECT
    event_id,
    user_id,
    movie_id,
    event_type,
    fromUnixTimestamp64Nano(k.timestamp.seconds * 1000000000 + k.timestamp.nanos, 'UTC') AS timestamp,
    device_type,
    session_id,
    progress_seconds
FROM cinema.kafka_events AS k;
