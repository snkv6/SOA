import logging
from datetime import timezone

from app import db

logger = logging.getLogger("processor")


class ValidationError(Exception):
    pass


def check_quantity(quantity):
    if quantity <= 0:
        raise ValidationError(f"Invalid quantity: {quantity} (must be positive)")


def add(available, reserved):
    return lambda a, r: (a + available, r + reserved)


def changes(event):
    event_type = event["event_type"]
    if event_type in ("PRODUCT_RECEIVED", "PRODUCT_SHIPPED", "PRODUCT_MOVED", "PRODUCT_RESERVED", "PRODUCT_RELEASED"):
        check_quantity(event["quantity"])

    if event_type == "PRODUCT_RECEIVED":
        return [(event["product_id"], event["zone_id"], add(event["quantity"], 0))]
    if event_type == "PRODUCT_SHIPPED":
        return [(event["product_id"], event["zone_id"], add(-event["quantity"], 0))]
    if event_type == "PRODUCT_MOVED":
        return [
            (event["product_id"], event["from_zone_id"], add(-event["quantity"], 0)),
            (event["product_id"], event["to_zone_id"], add(event["quantity"], 0)),
        ]
    if event_type == "PRODUCT_RESERVED":
        return [(event["product_id"], event["zone_id"], add(-event["quantity"], event["quantity"]))]
    if event_type == "PRODUCT_RELEASED":
        return [(event["product_id"], event["zone_id"], add(event["quantity"], -event["quantity"]))]
    if event_type == "INVENTORY_COUNTED":
        if event["counted_quantity"] < 0:
            raise ValidationError(f"Invalid counted_quantity: {event['counted_quantity']} (must be non-negative)")
        return [(event["product_id"], event["zone_id"], lambda a, r: (event["counted_quantity"], r))]
    if event_type == "ORDER_CREATED":
        for item in event["items"]:
            check_quantity(item["quantity"])
        return [(i["product_id"], i["zone_id"], add(-i["quantity"], i["quantity"])) for i in event["items"]]
    if event_type == "ORDER_COMPLETED":
        order = db.get_order(event["order_id"])
        if order is None:
            raise ValidationError(f"Order {event['order_id']} not found")
        return [(i.product_id, i.zone_id, add(0, -i.quantity)) for i in order.items]
    raise ValidationError(f"Unknown event_type: {event_type}")


def product_received_version(event):
    if "supplier_id" in event:
        return 2
    return 1


def process(event):
    if db.is_processed(event["event_id"]):
        return "duplicate"

    supplier_id = None
    if event["event_type"] == "PRODUCT_RECEIVED":
        version = product_received_version(event)
        if version == 2:
            supplier_id = event["supplier_id"]
        logger.info("PRODUCT_RECEIVED schema v%s, supplier_id=%s", version, supplier_id)

    event_at = event["timestamp"].astimezone(timezone.utc).replace(tzinfo=None)
    todo = changes(event)

    rows = {}
    for product_id, zone_id, change in todo:
        if (product_id, zone_id) not in rows:
            rows[(product_id, zone_id)] = db.get_stock(product_id, zone_id)
    for row in rows.values():
        if row is not None and row.last_event_at > event_at:
            return "outdated"

    stock = {}
    for key, row in rows.items():
        if row is None:
            stock[key] = (0, 0)
        else:
            stock[key] = (row.available_quantity, row.reserved_quantity)

    totals = {}
    for product_id, zone_id, change in todo:
        available, reserved = stock[(product_id, zone_id)]
        new_available, new_reserved = change(available, reserved)
        stock[(product_id, zone_id)] = (new_available, new_reserved)
        if product_id not in totals:
            totals[product_id] = db.get_total(product_id)
        totals[product_id][0] += new_available - available
        totals[product_id][1] += new_reserved - reserved

    db.save(event, event_at, stock, totals, supplier_id)
    return "applied"
