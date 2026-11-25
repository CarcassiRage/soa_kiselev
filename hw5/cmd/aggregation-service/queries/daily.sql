SELECT item.1 AS metric, '' AS dimension, item.2 AS value
FROM
(
    SELECT
        count() AS events,
        uniqExact(user_id) AS dau,
        countIf(event_type = 'VIEW_STARTED') AS started,
        countIf(event_type = 'VIEW_FINISHED') AS finished,
        avgOrNullIf(progress_seconds, event_type = 'VIEW_FINISHED') AS watch_seconds
    FROM cinema.unique_events
    WHERE toDate(timestamp) = {date:Date}
)
ARRAY JOIN [
    ('events', toFloat64(events)),
    ('dau', toFloat64(dau)),
    ('views_started', toFloat64(started)),
    ('views_finished', toFloat64(finished)),
    ('avg_watch_seconds', watch_seconds),
    ('view_conversion', toFloat64(finished) / nullIf(started, 0))
] AS item
FORMAT JSONEachRow
