-- Step 7: products dimension — the catalog, whose LIST PRICE changes over time.
--
-- This is our SECOND SCD2 surface (customers was the first). The key difference:
--   customers tracked STRING attributes (country/name/email);
--   products tracks a MONEY attribute (list_price) — a decimal, over time.
-- That price-over-time history is what lets gold answer "what did this product cost
-- AT THE TIME the order line was booked" (a point-in-time join, like the customer one).
--
-- Natural key = product_name, so it joins to the existing order_items.product (TEXT) with
-- NO change to order_items. We also carry a surrogate product_id PK (clean numeric key).
--
-- NOTE: applied manually against the live DB (the volume already exists, so init scripts
-- do not auto-run). Preserves existing orders/customers/order_items/bronze/silver state.

CREATE TABLE products (
    product_id   BIGINT PRIMARY KEY,
    product_name TEXT,            -- natural key — matches order_items.product
    category     TEXT,
    list_price   NUMERIC(10,2),   -- catalog price — MUTABLE; the SCD2 surface (money, not string)
    created_at   TIMESTAMP,
    updated_at   TIMESTAMP        -- app-maintained; drives CDC + is the SCD2 valid_from
);

INSERT INTO products (product_id, product_name, category, list_price, created_at, updated_at) VALUES
    (1, 'Widget',      'Hardware',   49.99,  now() - interval '400 days', now() - interval '400 days'),
    (2, 'Gadget',      'Hardware',   99.99,  now() - interval '400 days', now() - interval '400 days'),
    (3, 'Gizmo',       'Electronics',149.99, now() - interval '400 days', now() - interval '400 days'),
    (4, 'Doohickey',   'Accessories',19.99,  now() - interval '400 days', now() - interval '400 days'),
    (5, 'Thingamajig', 'Accessories',29.99,  now() - interval '400 days', now() - interval '400 days');

-- CDC readiness: full before-image on update/delete, same as the other tables.
ALTER TABLE products REPLICA IDENTITY FULL;
