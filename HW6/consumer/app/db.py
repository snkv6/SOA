import os
from datetime import datetime, timezone

from cassandra import ConsistencyLevel
from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile
from cassandra.policies import DCAwareRoundRobinPolicy, TokenAwarePolicy
from cassandra.query import BatchStatement, BatchType

from app import metrics

CASSANDRA_HOSTS = os.environ.get("CASSANDRA_HOSTS", "localhost").split(",")
WRITE_CONSISTENCY = ConsistencyLevel.QUORUM
READ_CONSISTENCY = ConsistencyLevel.QUORUM

profile = ExecutionProfile(
    load_balancing_policy=TokenAwarePolicy(DCAwareRoundRobinPolicy(local_dc="datacenter1")),
    consistency_level=READ_CONSISTENCY,
)
cluster = Cluster(CASSANDRA_HOSTS, execution_profiles={EXEC_PROFILE_DEFAULT: profile})
session = cluster.connect("warehouse")

select_processed = session.prepare("SELECT event_id FROM processed_events WHERE event_id = ?")
select_stock = session.prepare(
    "SELECT available_quantity, reserved_quantity, last_event_at FROM inventory_by_product_zone "
    "WHERE product_id = ? AND zone_id = ?"
)
select_total = session.prepare("SELECT total_available, total_reserved FROM inventory_by_product WHERE product_id = ?")
select_order = session.prepare("SELECT items FROM orders WHERE order_id = ?")

insert_stock = session.prepare(
    "INSERT INTO inventory_by_product_zone (product_id, zone_id, available_quantity, reserved_quantity, last_event_at) "
    "VALUES (?, ?, ?, ?, ?)"
)
insert_zone_stock = session.prepare(
    "INSERT INTO inventory_by_zone (zone_id, product_id, available_quantity, reserved_quantity) VALUES (?, ?, ?, ?)"
)
insert_total = session.prepare(
    "INSERT INTO inventory_by_product (product_id, total_available, total_reserved) VALUES (?, ?, ?)"
)
insert_history = session.prepare(
    "INSERT INTO events_by_product (product_id, event_at, event_id, zone_id, event_type, "
    "available_quantity, reserved_quantity, supplier_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
)
insert_order = session.prepare("INSERT INTO orders (order_id, status, items, created_at) VALUES (?, ?, ?, ?)")
complete_order = session.prepare("UPDATE orders SET status = ?, completed_at = ? WHERE order_id = ?")
insert_processed = session.prepare("INSERT INTO processed_events (event_id, processed_at) VALUES (?, ?)")


def check():
    session.execute("SELECT release_version FROM system.local")


def is_processed(event_id):
    return session.execute(select_processed, (event_id,)).one() is not None


def get_stock(product_id, zone_id):
    return session.execute(select_stock, (product_id, zone_id)).one()


def get_total(product_id):
    row = session.execute(select_total, (product_id,)).one()
    if row is None:
        return [0, 0]
    return [row.total_available, row.total_reserved]


def get_order(order_id):
    return session.execute(select_order, (order_id,)).one()


def save(event, event_at, stock, totals, supplier_id):
    batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=WRITE_CONSISTENCY)
    for (product_id, zone_id), (available, reserved) in stock.items():
        batch.add(insert_stock, (product_id, zone_id, available, reserved, event_at))
        batch.add(insert_zone_stock, (zone_id, product_id, available, reserved))
        batch.add(insert_history, (product_id, event_at, event["event_id"], zone_id, event["event_type"],
                                   available, reserved, supplier_id))
    for product_id, (available, reserved) in totals.items():
        batch.add(insert_total, (product_id, available, reserved))
    if event["event_type"] == "ORDER_CREATED":
        items = [(i["product_id"], i["zone_id"], i["quantity"]) for i in event["items"]]
        batch.add(insert_order, (event["order_id"], "CREATED", items, event_at))
    if event["event_type"] == "ORDER_COMPLETED":
        batch.add(complete_order, ("COMPLETED", event_at, event["order_id"]))
    batch.add(insert_processed, (event["event_id"], datetime.now(timezone.utc)))
    try:
        session.execute(batch)
    except Exception:
        metrics.cassandra_write_errors.inc()
        raise
