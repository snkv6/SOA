import logging
import os
import time

import psycopg

DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://analytics:analytics@localhost:5432/analytics")
MAX_ATTEMPTS = 3

logger = logging.getLogger("postgres")


def save(day, metrics, computed_at):
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            with psycopg.connect(DATABASE_URL) as conn:
                conn.execute("DELETE FROM daily_metrics WHERE metric_date = %s", (day,))
                for name, dimension, value in metrics:
                    conn.execute(
                        "INSERT INTO daily_metrics (metric_date, metric_name, dimension, value, computed_at) "
                        "VALUES (%s, %s, %s, %s, %s)",
                        (day, name, dimension, float(value), computed_at),
                    )
            return
        except psycopg.Error as e:
            if attempt == MAX_ATTEMPTS:
                raise
            logger.warning("postgres write failed (attempt %s/%s), retry in %ss: %s", attempt, MAX_ATTEMPTS, attempt, e)
            time.sleep(attempt)


def load(day):
    with psycopg.connect(DATABASE_URL) as conn:
        return conn.execute(
            "SELECT metric_date, metric_name, dimension, value, computed_at FROM daily_metrics "
            "WHERE metric_date = %s ORDER BY metric_name, dimension",
            (day,),
        ).fetchall()
