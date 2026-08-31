# Databricks pipeline — Customer 360

PySpark SQL port of the dbt project for Databricks / Unity Catalog.
Same layered design, same business logic, same tests — targeting the
`gotyme` catalog instead of SQL Server.

## Layout

| Notebook | What it does |
|---|---|
| `00_load_raw.py` | loads the four pipe-delimited CSVs from a Volume into `gotyme.default` Delta tables (idempotent — skips tables that already have rows) |
| `01_staging.py` | staging views in `gotyme.staging`: email/mobile cleanup, `is_duplicate_email`, `limit` → `credit_limit`, `transaction_direction` |
| `02_intermediate.py` | per-customer aggregation views in `gotyme.intermediate`, plus the `as_of_date` anchor |
| `03_customer_360.py` | gold Delta table `gotyme.marts.customer_360` (one row per customer), then `OPTIMIZE ... ZORDER BY (customer_id)` |
| `04_data_quality_checks.py` | full test suite: unique / not_null / relationships / accepted_values + the six singular tests; raises if any error-severity check fails |
| `run_pipeline.py` | runs everything end to end with `dbutils.notebook.run` |

## Schema layout (mirrors the SQL Server schemas)

| SQL Server | Databricks |
|---|---|
| `CaseStudyDB.dbo` (raw) | `gotyme.default` |
| `CaseStudyDB.staging` | `gotyme.staging` (views) |
| `CaseStudyDB.intermediate` | `gotyme.intermediate` (views) |
| `CaseStudyDB.marts` | `gotyme.marts` (Delta table) |

## How to run

1. Import this folder into your Databricks workspace (Repos or *Workspace > Import*).
2. Upload the four CSVs to a Unity Catalog Volume, e.g.:

   ```
   /Volumes/gotyme/default/raw/customer_raw.csv
   /Volumes/gotyme/default/raw/product_enrollments.csv
   /Volumes/gotyme/default/raw/crm_interactions.csv
   /Volumes/gotyme/default/raw/transaction_history.csv
   ```

   (If your tables already exist in `gotyme.default`, skip this — `00_load_raw`
   will detect them and do nothing.)
3. Open `run_pipeline.py`, set the `catalog` / `raw_path` widgets if needed, and *Run all*.
4. Query the result:

   ```sql
   SELECT * FROM gotyme.marts.customer_360;
   ```

## Notable T-SQL → Spark SQL translations

| T-SQL | Spark SQL |
|---|---|
| `DATEADD(day, -90, d)` | `DATE_SUB(d, 90)` |
| `DATEDIFF(day, a, b)` | `DATEDIFF(b, a)` (argument order flips) |
| `DATEDIFF(month, a, b)` | `(YEAR(b)-YEAR(a))*12 + (MONTH(b)-MONTH(a))` |
| age with birthday adjustment | `FLOOR(MONTHS_BETWEEN(as_of, dob) / 12)` |
| `[limit]` | `` `limit` `` |
| `'+63' + SUBSTRING(...)` | `CONCAT('+63', SUBSTRING(...))` |
| columnstore + nonclustered index | Delta + `OPTIMIZE ... ZORDER BY (customer_id)` |
