# Databricks notebook source
# MAGIC %md
# MAGIC # 04 — Data quality checks
# MAGIC Replicates the dbt test suite: generic checks (unique / not_null / accepted_values /
# MAGIC relationships) plus the six singular tests. Each check is a SQL query that must
# MAGIC return **0 rows** to pass. Checks marked `warn` do not fail the run.

# COMMAND ----------

dbutils.widgets.text("catalog", "gotyme")
CATALOG = dbutils.widgets.get("catalog")

# COMMAND ----------

CHECKS = []  # (name, severity, sql that returns offending rows)


def check(name: str, sql: str, severity: str = "error") -> None:
    CHECKS.append((name, severity, sql))


# ---------- generic: unique + not_null on every primary key ----------
for table, key in [
    (f"{CATALOG}.staging.stg_customers", "customer_id"),
    (f"{CATALOG}.staging.stg_product_enrollments", "product_id"),
    (f"{CATALOG}.staging.stg_crm_interactions", "interaction_id"),
    (f"{CATALOG}.staging.stg_transactions", "transaction_id"),
    (f"{CATALOG}.intermediate.int_customer_products", "customer_id"),
    (f"{CATALOG}.intermediate.int_customer_transactions", "customer_id"),
    (f"{CATALOG}.intermediate.int_customer_interactions", "customer_id"),
    (f"{CATALOG}.marts.customer_360", "customer_id"),
]:
    check(f"not_null: {table}.{key}",
          f"SELECT {key} FROM {table} WHERE {key} IS NULL")
    check(f"unique: {table}.{key}",
          f"SELECT {key} FROM {table} GROUP BY {key} HAVING COUNT(*) > 1")

# ---------- generic: relationships (foreign keys) ----------
check("fk: enrollments.customer_id -> customers", f"""
    SELECT e.customer_id FROM {CATALOG}.staging.stg_product_enrollments e
    LEFT JOIN {CATALOG}.staging.stg_customers c ON e.customer_id = c.customer_id
    WHERE c.customer_id IS NULL
""")
check("fk: interactions.customer_id -> customers", f"""
    SELECT i.customer_id FROM {CATALOG}.staging.stg_crm_interactions i
    LEFT JOIN {CATALOG}.staging.stg_customers c ON i.customer_id = c.customer_id
    WHERE c.customer_id IS NULL
""")
check("fk: transactions.customer_id -> customers", f"""
    SELECT t.customer_id FROM {CATALOG}.staging.stg_transactions t
    LEFT JOIN {CATALOG}.staging.stg_customers c ON t.customer_id = c.customer_id
    WHERE c.customer_id IS NULL
""")
check("fk: transactions.product_id -> enrollments", f"""
    SELECT t.product_id FROM {CATALOG}.staging.stg_transactions t
    LEFT JOIN {CATALOG}.staging.stg_product_enrollments p ON t.product_id = p.product_id
    WHERE p.product_id IS NULL
""")

# ---------- generic: accepted_values ----------
for table, column, values in [
    (f"{CATALOG}.staging.stg_customers", "gender", ["Male", "Female", "Other"]),
    (f"{CATALOG}.staging.stg_product_enrollments", "product_type", ["Savings", "Credit Card"]),
    (f"{CATALOG}.staging.stg_crm_interactions", "interaction_type", ["Call", "Chat", "Email"]),
    (f"{CATALOG}.staging.stg_transactions", "transaction_direction", ["inflow", "outflow"]),
    (f"{CATALOG}.marts.customer_360", "lifecycle_stage",
     ["New", "Active", "At Risk", "Dormant", "Never Active"]),
    (f"{CATALOG}.marts.customer_360", "value_segment",
     ["Platinum", "Gold", "Silver", "Bronze"]),
    (f"{CATALOG}.marts.customer_360", "engagement_level",
     ["Highly Engaged", "Engaged", "Previously Engaged", "Never Engaged"]),
    (f"{CATALOG}.marts.customer_360", "preferred_channel", ["Chat", "Email", "Call", "None"]),
    (f"{CATALOG}.marts.customer_360", "age_band", ["18-24", "25-34", "35-44", "45-54", "55+"]),
]:
    quoted = ", ".join(f"'{v}'" for v in values)
    check(f"accepted_values: {table}.{column}",
          f"SELECT {column} FROM {table} WHERE {column} NOT IN ({quoted})")

# ---------- singular tests ----------
check("customer_360 covers all customers", f"""
    SELECT c.customer_id
    FROM {CATALOG}.staging.stg_customers c
    LEFT JOIN {CATALOG}.marts.customer_360 g ON c.customer_id = g.customer_id
    WHERE g.customer_id IS NULL
""")

check("no duplicate customer emails", f"""
    SELECT email, COUNT(*) AS customers
    FROM {CATALOG}.staging.stg_customers
    GROUP BY email
    HAVING COUNT(*) > 1
""", severity="warn")

check("transactions match enrollment owner", f"""
    SELECT t.transaction_id
    FROM {CATALOG}.staging.stg_transactions t
    JOIN {CATALOG}.staging.stg_product_enrollments p ON t.product_id = p.product_id
    WHERE t.customer_id <> p.customer_id
""")

check("no future dates", f"""
    SELECT 'transaction' AS src, CAST(transaction_id AS STRING) AS id
    FROM {CATALOG}.staging.stg_transactions t
    CROSS JOIN {CATALOG}.intermediate.int_reference_date r
    WHERE CAST(t.transaction_date AS DATE) > r.as_of_date
    UNION ALL
    SELECT 'interaction', CAST(interaction_id AS STRING)
    FROM {CATALOG}.staging.stg_crm_interactions i
    CROSS JOIN {CATALOG}.intermediate.int_reference_date r
    WHERE i.interaction_date > r.as_of_date
""")

check("mobile standardized (+63, 13 chars)", f"""
    SELECT customer_id, mobile
    FROM {CATALOG}.staging.stg_customers
    WHERE mobile NOT LIKE '+63%' OR LENGTH(mobile) <> 13
""")

check("enrollment not before signup", f"""
    SELECT e.product_id
    FROM {CATALOG}.staging.stg_product_enrollments e
    JOIN {CATALOG}.staging.stg_customers c ON e.customer_id = c.customer_id
    WHERE e.enrollment_date < c.signup_date
""")

# COMMAND ----------

results = []
for name, severity, sql in CHECKS:
    failures = spark.sql(sql).count()
    if failures == 0:
        status = "PASS"
    elif severity == "warn":
        status = "WARN"
    else:
        status = "FAIL"
    results.append((name, severity, failures, status))
    print(f"{status:5} [{severity:5}] {name} ({failures} offending rows)")

# COMMAND ----------

import pandas as pd

summary = pd.DataFrame(results, columns=["check", "severity", "offending_rows", "status"])
display(spark.createDataFrame(summary))

counts = summary["status"].value_counts()
print(f"\n{counts.get('PASS', 0)} pass, {counts.get('WARN', 0)} warn, "
      f"{counts.get('FAIL', 0)} fail out of {len(summary)} checks")

if counts.get("FAIL", 0) > 0:
    raise Exception(f"{counts['FAIL']} data quality check(s) failed")
