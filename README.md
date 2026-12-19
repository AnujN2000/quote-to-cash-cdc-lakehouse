# Quote-to-Cash CDC Lakehouse

A **change-data-capture lakehouse** that models a commercial **quote → contract → order → booking**
lifecycle end-to-end: it captures every insert/update/delete from an OLTP Postgres source,
lands them as an immutable change log, and refines them through a **bronze → silver → gold**
medallion into versioned dimensions, an event-sourced financial ledger, and reconciled
business marts.

Built deliberately **naive-first**: every component was introduced only when a concrete
problem demanded it (watermark extraction → broke on deletes → CDC; copy-paste silver →
duplication → a spec-driven engine; and so on). The goal was to *understand* each pattern,
not to assemble a stack.

> **Status:** the full pipeline runs end-to-end and reconciles to the cent on a local
> Spark + Iceberg + Postgres stack, and has been ported to Databricks (Delta, Unity Catalog).
> Cloud port to **Azure Databricks + Azure Data Factory** is in progress (see
> [Roadmap](#roadmap)).

---

## Architecture

```mermaid
flowchart LR
    subgraph SRC["Source — Postgres (OLTP, mutable)"]
        G["workload generator<br/>(coherent lifecycle + live mutations)"]
        T["customers · products · quotes<br/>contracts · orders · order_items · booking_events"]
        G --> T
    end

    subgraph BRONZE["Bronze — immutable change log"]
        B["per-table CDC events<br/>(op · lsn · before · after) + snapshot 'r' events"]
    end

    subgraph SILVER["Silver"]
        S1["SCD1 current-state<br/>(spec-driven MERGE)"]
        S2["SCD2 dimensions<br/>customers · products"]
        L["bookings ledger<br/>(signed-sum net per item)"]
    end

    subgraph GOLD["Gold"]
        F["fct_order_items<br/>point-in-time joins + unknown-member"]
        M["revenue marts<br/>(from the financial ledger)"]
    end

    T -- "logical replication (WAL)" --> B
    B --> S1 --> F
    B --> S2 --> F
    B --> L --> F
    F --> M
```

**Stack:** Postgres (logical replication CDC) · PySpark · Apache Iceberg / Delta Lake ·
MinIO (S3) · Databricks (Unity Catalog, Lakeflow) · Docker Compose. *(Azure Databricks /
ADF / ADLS Gen2 port in progress.)*

---

## The hard problems (and how the design solves them)

Each of these is a deliberate, interview-grade problem — "what breaks if you do it naively,
and how does the design prevent it."

| Problem | Naive approach breaks because… | The design |
|---|---|---|
| **Capturing change** | An `updated_at` watermark **misses hard deletes** and collapses rows changed twice between runs. | Read the **WAL** (logical replication): every insert/update/delete becomes an ordered event with before/after images. |
| **Exactly-once** | The change log is **at-least-once** (duplicate `lsn`s). | Idempotent by construction — dedup by `lsn` (silver) and by `event_id` (ledger); writes are a deterministic function of the log. |
| **Initial load vs stream** | A separate "backfill then switch to streaming" guard is fragile. | **Unified log**: the snapshot emits each row as a synthetic `op='r'` event stamped with a boundary LSN into the *same* log; the boundary falls out of LSN ordering. |
| **Slowly-changing dimensions** | Overwriting a dimension loses history. | **SCD2** (hand-rolled with window functions *and* via Databricks `APPLY CHANGES`), with the first version floored to the entity's birth so historical facts aren't orphaned. |
| **Attributing facts correctly** | Joining a fact to a dimension's *current* row mislabels history (an April order billed to today's country). | **Point-in-time join**: each fact joins the dimension version valid **at event time** (`order_ts BETWEEN valid_from AND valid_to`). |
| **Late-arriving / RI gaps** | Dropping unmatched facts silently loses revenue. | **Unknown-member** pattern: no-match facts route to a sentinel, stay countable, and revenue still reconciles. |
| **Order amendments** | Mutating an order's value destroys the audit trail and breaks closed-period reporting. | **Event-sourced bookings ledger**: amendments post signed **DEBOOK/REBOOK** events; net value = `SUM(booking_amount)`; original is never touched. |
| **Trust** | "It works" isn't evidence. | **Reconciliation as a feature**: operational (order_items) vs financial (ledger) truth is cross-checked; gold revenue ties to the ledger **to the cent**. |
| **Ordering edge case** | A snapshot `'r'` event can share an LSN with the next change → non-deterministic window order → scrambled SCD2 chain. | Deterministic **tie-breaker**: at equal LSN, `'r'` sorts before real changes (it reflects the pre-change boundary state). |

---

## Data model

```
customers ─┐                                    (SCD2: country / segment)
           ├─< quotes ─1:1─> contracts ─1:many─> orders ─1:many─> order_items ─1:many─> booking_events
products ──┘   (accepted)    (multiyear term)   (monthly + one-off)  (lines)            (append-only ledger)
             (SCD2: price)
```

A **workload generator** (`src/generator.py`) builds one coherent dataset with enforced
referential + temporal integrity, plus a small set of **deliberate** late-arriving records
to exercise the unknown-member path. `tick` mode then streams live mutations (price changes,
customer moves, new orders, rebook/debook amendments) — each a CDC event.

---

## Run it locally

```bash
# 1. bring up Postgres + MinIO + Iceberg REST catalog + Spark
docker compose up -d

# 2. python deps
python -m venv .venv && . .venv/bin/activate && pip install -r requirements.txt

# 3. seed the coherent source, then stream some live activity
python src/generator.py seed
python src/generator.py tick 8

# 4. capture changes → bronze
python src/snapshot_source.py <table>    # per table, baseline
python src/cdc_consumer.py once          # stream the live changes

# 5. refine (inside the Spark container)
docker exec spark-iceberg spark-submit /home/iceberg/src/silver_merge.py       # SCD1
docker exec spark-iceberg spark-submit /home/iceberg/src/silver_scd2.py        # SCD2 customers
docker exec spark-iceberg spark-submit /home/iceberg/src/products_scd2.py      # SCD2 products
docker exec spark-iceberg spark-submit /home/iceberg/src/bookings_ledger.py    # ledger + reconciliation
docker exec spark-iceberg spark-submit /home/iceberg/src/gold_lifecycle.py     # gold marts
```

---

## Layout

```
src/              local pipeline (generator, CDC consumer, snapshot, silver, ledger, gold)
databricks/       cloud notebooks (silver, gold, managed SCD2 via Lakeflow) + CLI runner scripts
postgres/init/    source schema + seed
docker-compose.yml  local stack (Postgres, MinIO, Iceberg REST, Spark)
```

---

## Roadmap

- [x] CDC → bronze (logical replication, snapshot bootstrap)
- [x] Silver SCD1 (spec-driven MERGE), SCD2 dimensions (hand-rolled + `APPLY CHANGES`)
- [x] Event-sourced bookings ledger + dual-truth reconciliation
- [x] Gold point-in-time joins + unknown-member + revenue marts
- [x] Coherent workload generator (seed + live tick stream)
- [ ] Cloud port: **Azure Databricks + ADF + ADLS Gen2**
- [ ] CI/CD (GitHub Actions) + IaC (Terraform / Databricks Asset Bundles)
- [ ] Batch file-drop lane (contrasting arrival mechanic) + data contracts / schema evolution
