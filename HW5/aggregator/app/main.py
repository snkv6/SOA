import logging
import os
import threading
import time
from contextlib import asynccontextmanager
from datetime import date as Date, datetime, timedelta, timezone

from fastapi import FastAPI

from app import clickhouse, postgres, s3

INTERVAL_SECONDS = int(os.environ.get("AGGREGATION_INTERVAL_SECONDS", "60"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
logger = logging.getLogger("aggregator")

lock = threading.Lock()


def recompute(day):
    with lock:
        start = time.time()
        logger.info("aggregation started for %s", day)
        computed_at = datetime.now(timezone.utc).replace(microsecond=0)
        events, metrics, cohorts = clickhouse.compute(day)
        clickhouse.save(day, metrics, cohorts, computed_at)
        postgres.save(day, metrics, computed_at)
        logger.info("aggregation finished for %s: %s events processed, %s metrics, %.2f s",
                    day, events, len(metrics), time.time() - start)
        return events


def export(day):
    with lock:
        return s3.export(day)


def scheduler():
    while True:
        today = datetime.now(timezone.utc).date()
        for days_ago in range(8, -1, -1):
            day = today - timedelta(days=days_ago)
            try:
                recompute(day)
            except Exception:
                logger.exception("aggregation failed for %s", day)

        yesterday = today - timedelta(days=1)
        try:
            export(yesterday)
        except Exception:
            logger.exception("export failed for %s, will retry next time", yesterday)

        time.sleep(INTERVAL_SECONDS)


@asynccontextmanager
async def lifespan(app):
    threading.Thread(target=scheduler, daemon=True).start()
    yield


app = FastAPI(title="Movie Aggregator", lifespan=lifespan)


@app.post("/recompute")
def recompute_day(date: Date):
    events = recompute(date)
    return {"date": str(date), "events": events}


@app.post("/export")
def export_day(date: Date):
    return {"date": str(date), "path": export(date)}


@app.get("/health")
def health():
    return {"status": "ok"}
