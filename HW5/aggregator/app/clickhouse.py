import os

import clickhouse_connect

client = clickhouse_connect.get_client(
    host=os.environ.get("CLICKHOUSE_HOST", "localhost"),
    username="default",
    password=os.environ.get("CLICKHOUSE_PASSWORD", "clickhouse"),
)

def compute(day):
    stats = client.query("""
        SELECT
            count() AS events,
            uniqExact(user_id) AS dau,
            coalesce(avgIf(progress_seconds, event_type = 'VIEW_FINISHED'), 0) AS avg_watch_seconds,
            if(countIf(event_type = 'VIEW_STARTED') = 0, 0,
               countIf(event_type = 'VIEW_FINISHED') / countIf(event_type = 'VIEW_STARTED')) AS view_conversion
        FROM movie.events
        WHERE toDate(timestamp) = {day:Date}
    """, parameters={"day": day}).first_item
    metrics = [
        ("dau", "", stats["dau"]),
        ("avg_watch_seconds", "", stats["avg_watch_seconds"]),
        ("view_conversion", "", stats["view_conversion"]),
    ]

    top_movies = client.query("""
        SELECT movie_id, uniqExact(session_id) AS views
        FROM movie.events
        WHERE toDate(timestamp) = {day:Date} AND event_type = 'VIEW_STARTED'
        GROUP BY movie_id
        ORDER BY views DESC, movie_id
        LIMIT 10
    """, parameters={"day": day}).result_rows
    for movie_id, views in top_movies:
        metrics.append(("top_movies", movie_id, views))

    cohorts = client.query("""
        SELECT
            cohort_date,
            toUInt8(dateDiff('day', cohort_date, {day:Date})) AS day_number,
            count() AS cohort_size,
            countIf(user_id IN (SELECT user_id FROM movie.events WHERE toDate(timestamp) = {day:Date})) AS retained_users,
            retained_users / cohort_size AS retention
        FROM (
            SELECT user_id, min(toDate(timestamp)) AS cohort_date
            FROM movie.events
            WHERE toDate(timestamp) <= {day:Date}
            GROUP BY user_id
            HAVING cohort_date >= {day:Date} - 7
        )
        GROUP BY cohort_date
        ORDER BY cohort_date
    """, parameters={"day": day}).result_rows
    for cohort_date, day_number, cohort_size, retained_users, retention in cohorts:
        if day_number == 1:
            metrics.append(("retention_d1", "", retention))
        if day_number == 7:
            metrics.append(("retention_d7", "", retention))

    return stats["events"], metrics, cohorts


def save(day, metrics, cohorts, computed_at):
    client.command("DELETE FROM movie.daily_metrics WHERE metric_date = {day:Date}", parameters={"day": day})
    client.command("DELETE FROM movie.retention_cohort WHERE cohort_date + day_number = {day:Date}", parameters={"day": day})

    rows = [[day, name, dimension, float(value), computed_at] for name, dimension, value in metrics]
    client.insert("movie.daily_metrics", rows,
                  column_names=["metric_date", "metric_name", "dimension", "value", "computed_at"])

    if cohorts:
        rows = [[*cohort, computed_at] for cohort in cohorts]
        client.insert("movie.retention_cohort", rows,
                      column_names=["cohort_date", "day_number", "cohort_size", "retained_users", "retention", "computed_at"])
