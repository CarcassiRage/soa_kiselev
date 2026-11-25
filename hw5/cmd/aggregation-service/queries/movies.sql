SELECT 'movie_views' AS metric, movie_id AS dimension, toFloat64(count()) AS value
FROM cinema.unique_events
WHERE toDate(timestamp) = {date:Date} AND event_type = 'VIEW_STARTED'
GROUP BY movie_id
ORDER BY value DESC, movie_id
FORMAT JSONEachRow
