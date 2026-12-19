-- The source table. One table on purpose — we add more only when we need them.
--
-- Three properties of this table are deliberate, and each one will cause you pain later.
-- The pain is the curriculum. Do not "fix" them in the source; a real source is not
-- yours to fix.
--
--   1. `status` is MUTABLE.   A row does not just get created — it changes, repeatedly:
--                             PLACED -> PAID -> SHIPPED -> DELIVERED (or CANCELLED).
--                             A pipeline that only handles inserts is already wrong.
--   2. `updated_at` exists.   The source app maintains it. This is what will let us do
--                             incremental extraction later — and it is also what will
--                             betray us, in a way you should discover rather than be told.
--   3. `amount` has NULLs.    ~2% of rows. Real data is dirty. Cleaning belongs in the
--                             pipeline, not in a wish that the source were tidier.

CREATE TABLE orders (
    order_id    BIGINT PRIMARY KEY,
    customer_id BIGINT,
    amount      NUMERIC(10,2),
    status      TEXT,
    order_ts    TIMESTAMP,     -- when the order was placed. Never changes.
    updated_at  TIMESTAMP      -- when the row was last modified. Changes on every update.
);

INSERT INTO orders
SELECT
    g,
    1 + floor(random() * 5000)::int,
    CASE WHEN random() < 0.02 THEN NULL ELSE round((random() * 500 + 5)::numeric, 2) END,
    (ARRAY['PLACED','PAID','SHIPPED','DELIVERED','CANCELLED'])[1 + floor(random() * 5)::int],
    now() - (random() * 90 || ' days')::interval,
    now() - (random() * 10 || ' days')::interval
FROM generate_series(1, 50000) AS g;

-- An index on updated_at. Not decoration: the incremental extract we build in Step 3
-- will filter on this column, and without an index that filter is a full table scan
-- against a live production database. Notice that a choice made in the SOURCE schema
-- decides whether a PIPELINE pattern is even affordable.
CREATE INDEX idx_orders_updated_at ON orders (updated_at);
