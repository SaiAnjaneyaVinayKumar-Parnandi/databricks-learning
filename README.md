# Databricks Learning Projects

Hands-on projects built while learning Databricks on **Databricks Free Edition**, starting small and getting bigger with each project.

Background: Informatica developer (12+ years) moving into the Databricks / Lakehouse stack.

## Projects

| # | Project | What it covers |
|---|---------|----------------|
| 01 | [Hello Databricks](01_hello_databricks/) | Notebooks, serverless compute, DataFrames, lazy evaluation, filter / groupBy / orderBy, writing a Delta table with `saveAsTable`, querying it with `%sql` |
| 02 | [CSV Sales Cleaning](02_csv_sales/) | Uploading a CSV to a Unity Catalog Volume, `header` / `inferSchema`, data profiling (duplicates, nulls), `dropDuplicates`, rejected-rows table, `fillna`, overwrite save mode, SQL revenue check |
| 03 | [Product Profit](03_product_profit/) | Explicit schema (DDL string), reading a Delta table, left join as a lookup, orphan/unmatched detection, `withColumn` + `col()` derived columns, null behaviour in arithmetic vs `SUM`, `agg` + `alias`, matched/unmatched split, `DROP TABLE IF EXISTS` |

## Tech
PySpark · Spark SQL · Delta Lake · Unity Catalog · Databricks Free Edition

## Data
Uses the built-in `samples.nyctaxi.trips` dataset (public sample data).