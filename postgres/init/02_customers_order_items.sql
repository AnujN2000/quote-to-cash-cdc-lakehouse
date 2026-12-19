-- Step 5: grow the model from one table to a star.
--   customers   = a DIMENSION (slowly-changing descriptive attributes; SCD2 lives here)
--   order_items = a FACT child of orders (high volume; the star-schema join lives here)
--
-- NOTE: this file documents the schema, but it will NOT auto-run (the volume already
-- exists — init scripts run only on first init). It is applied manually against the live
-- DB so the existing orders / bronze / silver state is preserved.

-- ---------------------------------------------------------------------------
-- customers (dimension). ~5% null emails = realistic dirty data for silver.
-- ---------------------------------------------------------------------------
CREATE TABLE customers (
    customer_id BIGINT PRIMARY KEY,
    name        TEXT,
    email       TEXT,
    country     TEXT,
    created_at  TIMESTAMP,
    updated_at  TIMESTAMP        -- maintained by the app; drives CDC just like orders
);

INSERT INTO customers
SELECT
    g,
    'Customer ' || g,
    CASE WHEN random() < 0.05 THEN NULL ELSE 'user' || g || '@example.com' END,
    (ARRAY['US','IN','UK','DE','CA','AU'])[1 + floor(random() * 6)::int],
    now() - (random() * 365 || ' days')::interval,
    now() - (random() * 30  || ' days')::interval
FROM generate_series(1, 5000) AS g;

-- ---------------------------------------------------------------------------
-- order_items (fact). DELIBERATELY no FK constraint: the pipeline must enforce
-- referential integrity itself, not rely on the DB. order_id is drawn from 1..50000,
-- so a few rows reference orders we deleted (40, 42, 43, 201) -> orphans, on purpose.
-- ---------------------------------------------------------------------------
CREATE TABLE order_items (
    item_id    BIGINT PRIMARY KEY,
    order_id   BIGINT,          -- references orders(order_id), but NOT enforced here
    product    TEXT,
    qty        INT,
    unit_price NUMERIC(10,2)    -- money -> NUMERIC (base-10), never float
);

INSERT INTO order_items
SELECT
    g,
    1 + floor(random() * 50000)::int,
    (ARRAY['Widget','Gadget','Gizmo','Doohickey','Thingamajig'])[1 + floor(random() * 5)::int],
    1 + floor(random() * 5)::int,
    round((random() * 100 + 1)::numeric, 2)
FROM generate_series(1, 150000) AS g;

-- CDC readiness: full before-image on update/delete, same as orders.
ALTER TABLE customers   REPLICA IDENTITY FULL;
ALTER TABLE order_items REPLICA IDENTITY FULL;
