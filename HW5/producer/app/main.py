import logging
import os
import threading
import uuid
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Literal

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from app import generator
from app.kafka_producer import create_topic, register_schema, send

GENERATOR_ENABLED = os.environ.get("GENERATOR_ENABLED", "true") == "true"

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")


class Event(BaseModel):
    event_id: uuid.UUID
    user_id: str
    movie_id: str
    event_type: Literal["VIEW_STARTED", "VIEW_FINISHED", "VIEW_PAUSED", "VIEW_RESUMED", "LIKED", "SEARCHED"]
    timestamp: datetime
    device_type: Literal["MOBILE", "DESKTOP", "TV", "TABLET"]
    session_id: str
    progress_seconds: int | None = None


@asynccontextmanager
async def lifespan(app):
    topic_is_new = create_topic()
    register_schema()
    if GENERATOR_ENABLED:
        threading.Thread(target=generator.run, args=(topic_is_new,), daemon=True).start()
    yield


app = FastAPI(title="Movie Producer", lifespan=lifespan)


@app.post("/events")
def post_event(event: Event):
    data = event.model_dump()
    data["event_id"] = str(event.event_id)
    try:
        send(data)
    except Exception as e:
        raise HTTPException(503, f"failed to publish event: {e}")
    return {"event_id": data["event_id"]}


@app.get("/health")
def health():
    return {"status": "ok"}
