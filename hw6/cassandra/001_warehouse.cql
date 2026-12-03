CREATE KEYSPACE IF NOT EXISTS warehouse
WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 3};

USE warehouse;

CREATE TABLE IF NOT EXISTS inventory_by_product_zone (
    product_id text,
    zone_id text,
    available_quantity bigint,
    reserved_quantity bigint,
    order_reserved_quantity bigint,
    last_event_at timestamp,
    PRIMARY KEY (product_id, zone_id)
);

CREATE TABLE IF NOT EXISTS inventory_by_zone (
    zone_id text,
    product_id text,
    available_quantity bigint,
    reserved_quantity bigint,
    PRIMARY KEY (zone_id, product_id)
);

CREATE TABLE IF NOT EXISTS inventory_by_product (
    product_id text PRIMARY KEY,
    total_available bigint,
    total_reserved bigint
);

CREATE TABLE IF NOT EXISTS zones (
    zone_id text PRIMARY KEY,
    capacity bigint
);

INSERT INTO zones (zone_id, capacity) VALUES ('ZONE-A', 10000) IF NOT EXISTS;
INSERT INTO zones (zone_id, capacity) VALUES ('ZONE-B', 10000) IF NOT EXISTS;

CREATE TYPE IF NOT EXISTS order_item (
    product_id text,
    zone_id text,
    quantity int
);

CREATE TABLE IF NOT EXISTS orders_by_id (
    order_id text PRIMARY KEY,
    status text,
    items frozen<list<frozen<order_item>>>,
    last_event_at timestamp
);

CREATE TABLE IF NOT EXISTS processed_events (
    event_id text PRIMARY KEY,
    event_type text,
    event_time timestamp,
    status text,
    kafka_partition int,
    kafka_offset bigint,
    schema_version int,
    changes blob
);
