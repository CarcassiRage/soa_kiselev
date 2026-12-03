USE warehouse;

ALTER TABLE processed_events ADD IF NOT EXISTS supplier_id text;
ALTER TABLE inventory_by_product_zone ADD IF NOT EXISTS supplier_id text;
