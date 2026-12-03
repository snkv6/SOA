import logging
import os
import threading
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Literal

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from app import generator
from app.kafka_producer import register_schemas, send

GENERATOR_ENABLED = os.environ.get("GENERATOR_ENABLED", "true") == "true"

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")


class OrderItem(BaseModel):
    product_id: str
    zone_id: str
    quantity: int


class Event(BaseModel):
    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    event_type: Literal["PRODUCT_RECEIVED", "PRODUCT_SHIPPED", "PRODUCT_MOVED", "PRODUCT_RESERVED",
                        "PRODUCT_RELEASED", "INVENTORY_COUNTED", "ORDER_CREATED", "ORDER_COMPLETED"]
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    product_id: str | None = None
    zone_id: str | None = None
    from_zone_id: str | None = None
    to_zone_id: str | None = None
    quantity: int | None = None
    counted_quantity: int | None = None
    supplier_id: str | None = None
    order_id: str | None = None
    items: list[OrderItem] | None = None


@asynccontextmanager
async def lifespan(app):
    register_schemas()
    if GENERATOR_ENABLED:
        threading.Thread(target=generator.run, daemon=True).start()
    yield


app = FastAPI(title="WMS Service", lifespan=lifespan)


@app.post("/events")
def post_event(event: Event):
    data = event.model_dump(exclude_none=True)
    try:
        send(data)
    except Exception as e:
        raise HTTPException(503, f"failed to publish event: {e}")
    return {"event_id": data["event_id"]}


@app.get("/health")
def health():
    return {"status": "ok"}
