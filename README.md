# Databricks Learning Projects

Hands-on projects built while learning Databricks on **Databricks Free Edition**, starting small and getting bigger with each project.

Background: Informatica developer (12+ years) moving into the Databricks / Lakehouse stack.

## Projects

| # | Project | What it covers |
|---|---------|----------------|
| 01 | [Hello Databricks](01_hello_databricks/) | Notebooks, serverless compute, DataFrames, lazy evaluation, filter / groupBy / orderBy, writing a Delta table with `saveAsTable`, querying it with `%sql` |
| 02 | [CSV Sales Cleaning](02_csv_sales/) | Uploading a CSV to a Unity Catalog Volume, `header` / `inferSchema`, data profiling (duplicates, nulls), `dropDuplicates`, rejected-rows table, `fillna`, overwrite save mode, SQL revenue check |
| 03 | [Product Profit](03_product_profit/) | Explicit schema (DDL string), reading a Delta table, left join as a lookup, orphan/unmatched detection, `withColumn` + `col()` derived columns, null behaviour in arithmetic vs `SUM`, `agg` + `alias`, matched/unmatched split, `DROP TABLE IF EXISTS` |
| 04 | [Medallion Architecture](04_medallion/) | Bronze / Silver / Gold schemas; Bronze raw load (all strings, append, `ingested_at` + `_metadata.file_path` audit columns); Silver typing with `cast`, dedup on business key (survives duplicate loads), rejects + fill (overwrite); Gold built in SQL with `CREATE OR REPLACE TABLE ... AS SELECT` |
| 05 | [Delta Lake Internals](05_delta_internals/) | `DESCRIBE HISTORY`, time travel (`VERSION AS OF` / `versionAsOf`), `RESTORE` to undo a duplicate load, day-2 incremental file, idempotent `MERGE` upsert (update + insert, safe to re-run), `DELETE` of resolved rejects, refreshing Gold, `DESCRIBE DETAIL`, auto compaction (`OPTIMIZE`), `VACUUM` and retention vs time travel |
| 06 | [Auto Loader](06_auto_loader/) | Volumes as landing zone, `readStream` + `cloudFiles`, `schemaLocation`, `_rescued_data`, audit columns, `writeStream` with checkpoint + `trigger(availableNow=True)`, idempotent file ingestion (re-run = 0 new rows, new file = only that file), schema evolution (`UNKNOWN_FIELD_EXCEPTION` → `mergeSchema`) |
| 07 | [Jobs & Failures](07_jobs/) | 3-task Lakeflow Job (bronze → silver → gold) with dependencies, newest-version dedup with `row_number()` over a window, upstream-failed protection, root-cause analysis from task run output, Repair run, task retries, daily cron schedule (paused), job exported as YAML |
| 08 | [Unity Catalog Governance](08_governance/) | Ownership & implicit privileges, `SHOW GRANTS`, USE CATALOG / USE SCHEMA / SELECT hierarchy, least-privilege `GRANT` to `account users`, dynamic view masking with `current_user()`, grants lost on `CREATE OR REPLACE VIEW`, `REVOKE` (no cascade), automatic lineage & impact analysis |
| 09 | [Performance Concepts](09_performance/) | Reading `explain()` plans, narrow vs wide transformations, predicate pushdown & column pruning, partial → shuffle → final aggregation, `hashpartitioning`, ShuffledHashJoin vs BroadcastHashJoin, `F.broadcast()` hint and its risks, Photon, AQE, dynamic filtering, query profile |
| 10 | [Declarative Pipeline (capstone)](10_declarative_pipeline/) | Lakeflow Spark Declarative Pipelines (`pyspark.pipelines`): Auto Loader streaming table, materialized views, auto-built dependency graph, expectations (`expect_or_drop` vs `expect`, counted in UI), newest-version dedup, Gold business metrics, incremental refresh ("No change" vs "Full recompute") |


## Tech
PySpark · Spark SQL · Delta Lake · Unity Catalog · Databricks Free Edition

## Data
Uses the built-in `samples.nyctaxi.trips` dataset (public sample data).