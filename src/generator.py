"""Workload generator — one COHERENT, related lifecycle dataset in Postgres.

Replaces the old accumulated/random data (customers/orders/order_items/products seeded
independently + ad-hoc demo mutations) with a single designed dataset where the entities
actually relate and integrity is CONTROLLED (enforced where we want correctness, violated
on purpose where we want to teach).

The model (quote -> contract -> order -> item -> booking):

    customers --+                                     (SCD2 dim: country/segment change)
                +--< quotes --1:1--> contracts --1:many--> orders --1:many--> order_items --1:many--> booking_events
    products ---+   (accepted)       (multiyear,          (monthly over      (lines: product,        (append-only ledger:
                    (SCD2 dim)        term_months)         the term + one-off) qty, unit_price)        BOOK/DEBOOK/REBOOK)

Integrity RULES:
  ENFORCED (coherence): every order.customer_id exists; order under a contract has order_ts
    within [start,end]; order_ts >= customer.created_at; item.product exists; booking.item exists.
  DELIBERATE, LABELLED violations (small %): a few "late-arriving customer" orders whose order_ts
    predates the customer's created_at -> these become the unknown-member case in gold. (Intentional
    now, not the random accident the old data had.)

Modes:
  seed        wipe + build the coherent initial population (this is the 'r' snapshot state)
  tick [n]    apply n steps of business activity (price changes, customer moves, new orders with
              rebook/debook amendments, cancellations) -> CDC captures these as the live stream

Run: .venv/bin/python src/generator.py seed
     .venv/bin/python src/generator.py tick 5
"""
import random
import sys
from datetime import datetime, timedelta
from decimal import Decimal

import psycopg

DSN = "host=localhost port=5432 dbname=shop user=postgres password=postgres"
random.seed(42)                      # reproducible dataset
NOW = datetime.now()

COUNTRIES  = ["US", "IN", "UK", "DE", "CA", "AU"]
SEGMENTS   = ["SMB", "MID_MARKET", "ENTERPRISE"]
CATEGORIES = ["Hardware", "Software", "Services", "Accessories"]
PRODUCT_WORDS = ["Widget", "Gadget", "Gizmo", "Doohickey", "Thingamajig", "Sprocket",
                 "Cog", "Gasket", "Flange", "Bracket", "Module", "Panel", "Sensor",
                 "Relay", "Coupler", "Adapter", "Connector", "Valve", "Rotor", "Bearing"]

N_CUSTOMERS = 500
N_PRODUCTS  = len(PRODUCT_WORDS)     # 20
N_QUOTES    = 300

SCHEMA_SQL = """
DROP TABLE IF EXISTS booking_events, order_items, orders, contracts, quotes, products, customers CASCADE;

CREATE TABLE customers (
    customer_id BIGINT PRIMARY KEY,
    name        TEXT, email TEXT, country TEXT, segment TEXT,
    created_at  TIMESTAMP, updated_at TIMESTAMP          -- SCD2 dim (country/segment)
);
CREATE TABLE products (
    product_id   BIGINT PRIMARY KEY,
    product_name TEXT, category TEXT, list_price NUMERIC(10,2),
    created_at   TIMESTAMP, updated_at TIMESTAMP         -- SCD2 dim (list_price)
);
CREATE TABLE quotes (
    quote_id    BIGINT PRIMARY KEY,
    customer_id BIGINT, quote_date DATE, valid_until DATE,
    status      TEXT, amount NUMERIC(12,2),
    created_at  TIMESTAMP, updated_at TIMESTAMP
);
CREATE TABLE contracts (
    contract_id  BIGINT PRIMARY KEY,
    quote_id     BIGINT, customer_id BIGINT,
    start_date   DATE, end_date DATE, term_months INT, billing_freq TEXT,
    status       TEXT, created_at TIMESTAMP, updated_at TIMESTAMP
);
CREATE TABLE orders (
    order_id    BIGINT PRIMARY KEY,
    contract_id BIGINT,                                  -- NULLABLE: one-off orders have no contract
    customer_id BIGINT, order_ts TIMESTAMP, status TEXT,
    created_at  TIMESTAMP, updated_at TIMESTAMP
);
CREATE TABLE order_items (
    item_id    BIGINT PRIMARY KEY,
    order_id   BIGINT, product_id BIGINT, qty INT, unit_price NUMERIC(10,2),
    created_at TIMESTAMP                                 -- immutable fact
);
CREATE TABLE booking_events (
    event_id          BIGINT PRIMARY KEY,                -- idempotency anchor
    item_id           BIGINT, order_id BIGINT, customer_id BIGINT, product_id BIGINT,
    event_type        TEXT,                              -- BOOK / DEBOOK / REBOOK
    reason_code       TEXT,                              -- INITIAL / QTY_CHANGE / PRICE_CORRECTION / CANCELLATION / UPSELL
    qty               INT, unit_price NUMERIC(10,2),
    booking_amount    NUMERIC(12,2),                     -- SIGNED (debook negative); SUM = net
    reverses_event_id BIGINT,                            -- which event this amends (NULL for initial)
    currency          TEXT,
    effective_date    DATE,                              -- business date the booking belongs to
    posted_at         TIMESTAMP                          -- when recorded
);
-- CDC readiness: full before-image on every table (SCD2 needs it; deletes need it).
ALTER TABLE customers REPLICA IDENTITY FULL;
ALTER TABLE products  REPLICA IDENTITY FULL;
ALTER TABLE quotes    REPLICA IDENTITY FULL;
ALTER TABLE contracts REPLICA IDENTITY FULL;
ALTER TABLE orders    REPLICA IDENTITY FULL;
ALTER TABLE order_items REPLICA IDENTITY FULL;
ALTER TABLE booking_events REPLICA IDENTITY FULL;

-- counters the generator advances (so `tick` keeps allocating fresh ids across runs)
CREATE TABLE IF NOT EXISTS _gen_counters (name TEXT PRIMARY KEY, val BIGINT);
"""


def days_ago(n):      return NOW - timedelta(days=n)
def money(x):         return Decimal(x).quantize(Decimal("0.01"))


def seed(conn):
    conn.execute(SCHEMA_SQL)

    # ── customers: born in the past 100..730 days (so they predate their orders) ──
    customers = []
    for cid in range(1, N_CUSTOMERS + 1):
        born = days_ago(random.randint(100, 730))
        customers.append((cid, f"Customer {cid}",
                          None if random.random() < 0.05 else f"user{cid}@example.com",
                          random.choice(COUNTRIES), random.choice(SEGMENTS), born, born))
    conn.cursor().executemany(
        "INSERT INTO customers VALUES (%s,%s,%s,%s,%s,%s,%s)", customers)

    # ── products: all born ~2 years ago, initial list price ──
    products = []
    for pid in range(1, N_PRODUCTS + 1):
        born = days_ago(730)
        products.append((pid, PRODUCT_WORDS[pid - 1], random.choice(CATEGORIES),
                         money(random.uniform(10, 500)), born, born))
    conn.cursor().executemany(
        "INSERT INTO products VALUES (%s,%s,%s,%s,%s,%s)", products)
    price = {p[0]: p[3] for p in products}          # product_id -> current list_price

    # ── quotes: from a customer, dated after that customer was born ──
    cust_born = {c[0]: c[5] for c in customers}
    quotes = []
    for qid in range(1, N_QUOTES + 1):
        cid = random.randint(1, N_CUSTOMERS)
        # quote some time after the customer existed, within the last ~1.5y
        earliest = max(cust_born[cid], days_ago(550))
        span = max((NOW - earliest).days - 40, 1)
        qdate = (earliest + timedelta(days=random.randint(0, span))).date()
        status = random.choices(["ACCEPTED", "SENT", "EXPIRED", "REJECTED"],
                                weights=[70, 12, 10, 8])[0]
        quotes.append((qid, cid, qdate, qdate + timedelta(days=30), status,
                       money(random.uniform(500, 50000)),
                       datetime.combine(qdate, datetime.min.time()),
                       datetime.combine(qdate, datetime.min.time())))
    conn.cursor().executemany(
        "INSERT INTO quotes VALUES (%s,%s,%s,%s,%s,%s,%s,%s)", quotes)

    # ── contracts: 1:1 from ACCEPTED quotes; multiyear term ──
    contracts = []
    next_contract = 1
    for q in quotes:
        if q[4] != "ACCEPTED":
            continue
        qid, cid, qdate = q[0], q[1], q[2]
        start = qdate + timedelta(days=random.randint(1, 10))
        term = random.choice([12, 24, 36])
        end = start + timedelta(days=30 * term)
        status = "EXPIRED" if end < NOW.date() else "ACTIVE"
        contracts.append((next_contract, qid, cid, start, end, term, "MONTHLY", status,
                          datetime.combine(start, datetime.min.time()),
                          datetime.combine(start, datetime.min.time())))
        next_contract += 1
    conn.cursor().executemany(
        "INSERT INTO contracts VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)", contracts)

    # ── orders: monthly over each contract's elapsed term, + some one-off orders ──
    orders, order_items, bookings = [], [], []
    oid = iid = eid = 1

    def add_order(contract_id, cid, ts, status):
        nonlocal oid, iid, eid
        orders.append((oid, contract_id, cid, ts, status, ts, ts))
        for _ in range(random.randint(1, 3)):             # 1-3 lines per order
            pid = random.randint(1, N_PRODUCTS)
            qty = random.randint(1, 5)
            up = price[pid]                               # unit price = product's list price now
            order_items.append((iid, oid, pid, qty, up, ts))
            amt = money(qty * up)
            # one INITIAL BOOK per line (append-only ledger seed)
            bookings.append((eid, iid, oid, cid, pid, "BOOK", "INITIAL",
                             qty, up, amt, None, "USD", ts.date(), ts))
            iid += 1
            eid += 1
        oid += 1

    for c in contracts:
        contract_id, cid, start, end = c[0], c[2], c[3], c[4]
        m = 0
        while True:
            ts = datetime.combine(start, datetime.min.time()) + timedelta(days=30 * m)
            if ts > NOW or ts.date() > end:
                break
            add_order(contract_id, cid, ts,
                      random.choice(["PLACED", "PAID", "SHIPPED", "DELIVERED", "CANCELLED"]))
            m += 1

    # ~300 one-off orders (no contract), coherent: order_ts >= customer birth
    for _ in range(300):
        cid = random.randint(1, N_CUSTOMERS)
        ts = cust_born[cid] + timedelta(days=random.randint(1, max((NOW - cust_born[cid]).days, 2)))
        if ts > NOW:
            ts = NOW - timedelta(days=1)
        add_order(None, cid, ts, random.choice(["PLACED", "SHIPPED", "DELIVERED", "CANCELLED"]))

    # ── DELIBERATE, labelled violation: ~2% late-arriving-customer orders ──
    # order_ts set BEFORE the customer's created_at -> no customer-version covers it ->
    # unknown-member in gold. Intentional, so the reconciliation lesson stays alive.
    n_late = int(len(orders) * 0.02)
    for _ in range(n_late):
        cid = random.randint(1, N_CUSTOMERS)
        ts = cust_born[cid] - timedelta(days=random.randint(10, 60))   # BEFORE birth
        add_order(None, cid, ts, "PLACED")

    conn.cursor().executemany(
        "INSERT INTO orders VALUES (%s,%s,%s,%s,%s,%s,%s)", orders)
    conn.cursor().executemany(
        "INSERT INTO order_items VALUES (%s,%s,%s,%s,%s,%s)", order_items)
    conn.cursor().executemany(
        "INSERT INTO booking_events VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)", bookings)

    # persist counters so tick() allocates fresh ids
    conn.cursor().executemany(
        "INSERT INTO _gen_counters VALUES (%s,%s) ON CONFLICT (name) DO UPDATE SET val=EXCLUDED.val",
        [("order", oid), ("item", iid), ("event", eid)])

    print(f"seed complete:")
    print(f"  customers      {len(customers):>6}")
    print(f"  products       {len(products):>6}")
    print(f"  quotes         {len(quotes):>6}  ({sum(1 for q in quotes if q[4]=='ACCEPTED')} accepted)")
    print(f"  contracts      {len(contracts):>6}")
    print(f"  orders         {len(orders):>6}  ({n_late} deliberate late-arriving)")
    print(f"  order_items    {len(order_items):>6}")
    print(f"  booking_events {len(bookings):>6}  (all INITIAL books)")


# ════════════════════════════════════════════════════════════════════════════
# tick — one step of business activity. Each mutation is its own commit, so CDC
# captures them as the live change stream (dims → SCD2, bookings → the ledger).
# ════════════════════════════════════════════════════════════════════════════

def _next_id(conn, name):
    """Allocate one fresh id from a persisted counter (survives across runs)."""
    return conn.execute(
        "UPDATE _gen_counters SET val = val + 1 WHERE name = %s RETURNING val - 1",
        (name,)).fetchone()[0]


BOOK_COLS = "INSERT INTO booking_events VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)"


def _price_change(conn):
    pid = random.randint(1, N_PRODUCTS)
    old = conn.execute("SELECT list_price FROM products WHERE product_id=%s", (pid,)).fetchone()[0]
    new = money(float(old) * random.uniform(1.03, 1.15))      # raise 3–15%
    conn.execute("UPDATE products SET list_price=%s, updated_at=now() WHERE product_id=%s", (new, pid))
    return f"price: product {pid} {old} -> {new}"


def _customer_move(conn):
    cid = random.randint(1, N_CUSTOMERS)
    old = conn.execute("SELECT country FROM customers WHERE customer_id=%s", (cid,)).fetchone()[0]
    new = random.choice([c for c in COUNTRIES if c != old])
    conn.execute("UPDATE customers SET country=%s, updated_at=now() WHERE customer_id=%s", (new, cid))
    return f"move:  customer {cid} {old} -> {new}"


def _new_order(conn):
    row = conn.execute(
        "SELECT contract_id, customer_id FROM contracts WHERE status='ACTIVE' ORDER BY random() LIMIT 1"
    ).fetchone()
    contract_id, cid = row if row else (None, random.randint(1, N_CUSTOMERS))
    ts = datetime.now()
    oid = _next_id(conn, "order")
    conn.execute("INSERT INTO orders VALUES (%s,%s,%s,%s,%s,%s,%s)",
                 (oid, contract_id, cid, ts, "PLACED", ts, ts))
    for _ in range(random.randint(1, 2)):
        iid = _next_id(conn, "item")
        pid = random.randint(1, N_PRODUCTS)
        qty = random.randint(1, 5)
        up = conn.execute("SELECT list_price FROM products WHERE product_id=%s", (pid,)).fetchone()[0]
        conn.execute("INSERT INTO order_items VALUES (%s,%s,%s,%s,%s,%s)", (iid, oid, pid, qty, up, ts))
        eid = _next_id(conn, "event")
        conn.execute(BOOK_COLS, (eid, iid, oid, cid, pid, "BOOK", "INITIAL",
                                 qty, up, money(qty * up), None, "USD", ts.date(), ts))
    return f"order: new order {oid} (contract {contract_id})"


def _amend(conn):
    """The rebook/debook centerpiece: amend an already-booked item with signed events."""
    row = conn.execute("""
        SELECT i.item_id, i.order_id, i.product_id, i.qty, i.unit_price,
               o.customer_id, s.net, s.init_eid
        FROM order_items i
        JOIN orders o ON o.order_id = i.order_id
        JOIN LATERAL (SELECT SUM(booking_amount) net, MIN(event_id) init_eid
                      FROM booking_events b WHERE b.item_id = i.item_id) s ON true
        WHERE s.net > 0
        ORDER BY random() LIMIT 1
    """).fetchone()
    if not row:
        return "amend: (none eligible)"
    item_id, order_id, product_id, qty, up, cid, net, init_eid = row
    ts = datetime.now()
    reason = random.choice(["QTY_CHANGE", "PRICE_CORRECTION", "CANCELLATION", "UPSELL"])

    def post(etype, q, uprice, amt):
        eid = _next_id(conn, "event")
        conn.execute(BOOK_COLS, (eid, item_id, order_id, cid, product_id, etype, reason,
                                 q, uprice, money(amt), init_eid, "USD", ts.date(), ts))

    if reason == "QTY_CHANGE":
        new_qty = max(1, qty + random.choice([-2, -1, 2, 3]))
        post("DEBOOK", -qty, up, -net)                 # reverse current net
        post("REBOOK", new_qty, up, new_qty * up)      # book new value
    elif reason == "PRICE_CORRECTION":
        new_price = money(float(up) * random.uniform(0.85, 0.95))
        post("DEBOOK", -qty, up, -net)
        post("REBOOK", qty, new_price, qty * new_price)
    elif reason == "CANCELLATION":
        post("DEBOOK", -qty, up, -net)                 # net -> 0, no rebook
        conn.execute("UPDATE orders SET status='CANCELLED', updated_at=now() WHERE order_id=%s", (order_id,))
    else:  # UPSELL — an addition, not a reversal
        extra = random.randint(1, 3)
        post("BOOK", extra, up, extra * up)
    return f"amend: item {item_id} {reason}"


def _progress(conn):
    conn.execute("""UPDATE orders SET status='SHIPPED', updated_at=now()
        WHERE order_id IN (SELECT order_id FROM orders WHERE status='PLACED' ORDER BY random() LIMIT 5)""")


def tick(conn, steps):
    for i in range(1, steps + 1):
        msgs = [_price_change(conn), _customer_move(conn), _new_order(conn), _amend(conn)]
        _progress(conn)
        print(f"-- tick {i} --")
        for m in msgs:
            print(f"   {m}")
    print(f"\n{steps} tick(s) applied. Each change committed → CDC slot will have captured it.")


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "seed"
    with psycopg.connect(DSN, autocommit=True) as conn:
        if mode == "seed":
            seed(conn)
        elif mode == "tick":
            tick(conn, int(sys.argv[2]) if len(sys.argv) > 2 else 1)
        else:
            sys.exit(f"unknown mode '{mode}' (use: seed | tick [n])")
