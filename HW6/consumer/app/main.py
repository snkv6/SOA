import logging
import threading
from contextlib import asynccontextmanager

from fastapi import FastAPI, Response
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from app import db, kafka_consumer

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")


@asynccontextmanager
async def lifespan(app):
    kafka_consumer.start()
    threading.Thread(target=kafka_consumer.watch_lag, daemon=True).start()
    yield
    kafka_consumer.stop()


app = FastAPI(title="Warehouse Consumer", lifespan=lifespan)


@app.get("/health")
def health():
    try:
        kafka_consumer.check()
        db.check()
    except Exception as e:
        return JSONResponse(status_code=503, content={"status": "unavailable", "error": str(e)})
    return {"status": "ok"}


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/consumer/stop")
def stop_consumer():
    kafka_consumer.stop()
    return {"status": "stopped"}


@app.post("/consumer/start")
def start_consumer():
    kafka_consumer.start()
    return {"status": "started"}
