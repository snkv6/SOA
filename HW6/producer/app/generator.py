import logging
import random
import time
import uuid
from datetime import datetime, timezone

from app.kafka_producer import send

logger = logging.getLogger("generator")


def random_event():
    zones = [f"GEN-ZONE-{i}" for i in range(1, 4)]
    zone_id = random.choice(zones)
    event = {
        "event_id": str(uuid.uuid4()),
        "event_type": random.choice(["PRODUCT_RECEIVED", "PRODUCT_RECEIVED", "PRODUCT_SHIPPED", "PRODUCT_MOVED",
                                     "PRODUCT_RESERVED", "PRODUCT_RELEASED"]),
        "timestamp": datetime.now(timezone.utc),
        "product_id": f"GEN-SKU-{random.randint(1, 5)}",
        "zone_id": zone_id,
        "quantity": random.randint(1, 5),
    }
    if event["event_type"] == "PRODUCT_RECEIVED":
        event["quantity"] = random.randint(10, 50)
    if event["event_type"] == "PRODUCT_MOVED":
        event["from_zone_id"] = zone_id
        event["to_zone_id"] = random.choice([z for z in zones if z != zone_id])
    return event


def run():
    while True:
        try:
            send(random_event())
        except Exception:
            logger.exception("failed to send event")
        time.sleep(1)
