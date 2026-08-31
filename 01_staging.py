# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Staging layer
# MAGIC One view per source: cleaning, renaming, typing (mirrors the dbt staging models).
# MAGIC
# MAGIC | View | Cleaning applied |
# MAGIC |---|---|
# MAGIC | `stg_customers` | email lower-cased/trimmed, mobile standardized to +63, `is_duplicate_email` flag |
# MAGIC | `stg_product_enrollments` | `limit` renamed to `credit_limit` (reserved word) |
# MAGIC | `stg_crm_interactions` | pass-through with explicit column list |
# MAGIC | `stg_transactions` | derived `transaction_direction` (negative = outflow) |

# COMMAND ----------

dbutils.widgets.text("catalog", "gotyme")
CATALOG = dbutils.widgets.get("catalog")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.staging")

# COMMAND ----------

# MAGIC %md ## stg_customers

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.staging.stg_customers AS
WITH cleaned AS (
    SELECT
        customer_id,
        TRIM(first_name)                        AS first_name,
        TRIM(last_name)                         AS last_name,
        LOWER(TRIM(email))                      AS email,
        CASE
            WHEN mobile LIKE '0%'   THEN CONCAT('+63', SUBSTRING(mobile, 2))
            WHEN mobile LIKE '+63%' THEN mobile
            ELSE mobile
        END                                     AS mobile,
        gender,
        date_of_birth,
        signup_date
    FROM {CATALOG}.default.customer_raw
)

SELECT
    c.*,
    CASE WHEN dup.email IS NOT NULL THEN 1 ELSE 0 END AS is_duplicate_email
FROM cleaned c
LEFT JOIN (
    SELECT email
    FROM cleaned
    GROUP BY email
    HAVING COUNT(*) > 1
) dup ON c.email = dup.email
""")

# COMMAND ----------

# MAGIC %md ## stg_product_enrollments

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.staging.stg_product_enrollments AS
SELECT
    product_id,
    customer_id,
    product_type,
    enrollment_date,
    `limit` AS credit_limit
FROM {CATALOG}.default.product_enrollments
""")

# COMMAND ----------

# MAGIC %md ## stg_crm_interactions

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.staging.stg_crm_interactions AS
SELECT
    interaction_id,
    customer_id,
    interaction_type,
    interaction_date
FROM {CATALOG}.default.crm_interactions
""")

# COMMAND ----------

# MAGIC %md ## stg_transactions

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.staging.stg_transactions AS
SELECT
    transaction_id,
    product_id,
    customer_id,
    transaction_amount,
    closing_balance,
    transaction_date,
    CASE WHEN transaction_amount < 0 THEN 'outflow' ELSE 'inflow' END AS transaction_direction
FROM {CATALOG}.default.transaction_history
""")

# COMMAND ----------

for v in ["stg_customers", "stg_product_enrollments", "stg_crm_interactions", "stg_transactions"]:
    print(f"{v}: {spark.table(f'{CATALOG}.staging.{v}').count():,} rows")
