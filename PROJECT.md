# Lakehouse on Databricks: what this starter gives you

This folder is your ProjLabs lab with the Fernhill project's starter files added.

The project has two kinds of step:

- **Transformation code**, which you write and test here with local PySpark and Delta Lake: the repository
  layout and Spark test fixture, the silver customer transformation, the idempotent MERGE, the SCD2
  dimension, silver orders and daily revenue, the quality report and constraints, and the merge-debugging
  exercise. ProjLabs' code checks cover these.
- **Databricks steps**, which need a workspace (Free Edition works): Unity Catalog schemas, Auto Loader
  ingestion, publishing tables, the clustering choice and the Lakeflow Job. You run these in Databricks and
  confirm the results yourself.

| Provided | What it is |
|----------|------------|
| `fernhill_lake/` | The sample files, generated: the CRM change feed and 60 daily order files. You do not change it. |
| `tests/test_smoke.py` | Two tests that pass once your `spark` fixture in `tests/conftest.py` is right. |
| `debug/merge_v0.py` | The merge that produced duplicate customers, for the debugging step. |
| `conf/env.yml` | The catalog name your notebooks use. |
| `src/lakehouse/` | The lab's own helpers (`get_spark()` for notebooks). |

## The sample files

    python -m fernhill_lake generate

writes `data/landing/crm/changes_YYYYMMDD_HH.jsonl` (about 15,600 change events in hourly files) and
`data/landing/orders/orders_YYYYMMDD.csv` (60 daily files; `gift_wrap` appears on day 41). The folder is
git-ignored. For the Databricks steps, upload `data/landing/crm/` to your volume, and the order files in
two goes as the Auto Loader step says: days 1 to 40 first, days 41 to 60 after the first run, so the
stream meets `gift_wrap` as a schema change.

In tests, use the same data without files:

    from fernhill_lake import data
    events = data.cdc_events()                     # every event, as delivered
    batch = data.cdc_batch(17, events)             # the events that arrived on day 17
    df = spark.createDataFrame([data.cdc_row(e) for e in batch],
        "op string, lsn long, event_ts timestamp, customer_id long, email string, "
        "first_name string, last_name string, country_code string, loyalty_tier string")

## Table names

In Databricks your tables are `fernhill.silver.customers` and so on. Local Spark has no Unity Catalog, so
your functions take the table name as an argument, and local tests pass a Delta table of their own.
