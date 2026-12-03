CREATE KEYSPACE IF NOT EXISTS warehouse
WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 3};

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product_zone (
    product_id text,
    zone_id text,
    available_quantity int,
    reserved_quantity int,
    last_event_at timestamp,
    PRIMARY KEY ((product_id, zone_id))
);

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product (
    product_id text,
    total_available int,
    total_reserved int,
    PRIMARY KEY (product_id)
);

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_zone (
    zone_id text,
    product_id text,
    available_quantity int,
    reserved_quantity int,
    PRIMARY KEY ((zone_id), product_id)
);

CREATE TYPE IF NOT EXISTS warehouse.order_item (
    product_id text,
    zone_id text,
    quantity int
);

CREATE TABLE IF NOT EXISTS warehouse.orders (
    order_id text,
    status text,
    items list<frozen<order_item>>,
    created_at timestamp,
    completed_at timestamp,
    PRIMARY KEY (order_id)
);

CREATE TABLE IF NOT EXISTS warehouse.events_by_product (
    product_id text,
    event_at timestamp,
    event_id text,
    zone_id text,
    event_type text,
    available_quantity int,
    reserved_quantity int,
    PRIMARY KEY ((product_id), event_at, event_id, zone_id)
) WITH CLUSTERING ORDER BY (event_at DESC, event_id ASC, zone_id ASC);

CREATE TABLE IF NOT EXISTS warehouse.processed_events (
    event_id text,
    processed_at timestamp,
    PRIMARY KEY (event_id)
);
