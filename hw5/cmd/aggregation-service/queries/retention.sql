WITH
    activity AS
    (
        SELECT user_id, toDate(timestamp) AS day
        FROM cinema.events
        WHERE event_type = 'VIEW_STARTED' AND toDate(timestamp) <= {as_of:Date}
        GROUP BY user_id, day
    ),
    cohorts AS
    (
        SELECT user_id, min(day) AS first_day
        FROM activity
        GROUP BY user_id
    ),
    returns AS
    (
        SELECT a.user_id AS user_id, dateDiff('day', c.first_day, a.day) AS age
        FROM activity AS a INNER JOIN cohorts AS c ON a.user_id = c.user_id
        WHERE c.first_day = {date:Date}
            AND a.day BETWEEN {date:Date} AND addDays({date:Date}, 7)
    )
SELECT
    concat('retention_d', toString(day_number)) AS metric,
    '' AS dimension,
    if(
        day_number > 0 AND addDays({date:Date}, day_number) >= {as_of:Date},
        NULL,
        toFloat64(returned[day_number + 1]) / nullIf(cohort_size, 0)
    ) AS value
FROM
(
    SELECT
        uniqExactIf(user_id, age = 0) AS cohort_size,
        [
            uniqExactIf(user_id, age = 0),
            uniqExactIf(user_id, age = 1),
            uniqExactIf(user_id, age = 2),
            uniqExactIf(user_id, age = 3),
            uniqExactIf(user_id, age = 4),
            uniqExactIf(user_id, age = 5),
            uniqExactIf(user_id, age = 6),
            uniqExactIf(user_id, age = 7)
        ] AS returned
    FROM returns
)
ARRAY JOIN range(8) AS day_number
FORMAT JSONEachRow
