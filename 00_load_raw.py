# Databricks notebook source
# MAGIC %md
# MAGIC # 00 — Load raw CSVs into Unity Catalog
# MAGIC Loads the four pipe-delimited CSVs into `gotyme.default` as Delta tables.
# MAGIC Idempotent: a table that already exists **and contains rows** is skipped.
# MAGIC
# MAGIC Upload the CSVs to a Unity Catalog Volume first, then point `raw_path` at it.

# COMMAND ----------

dbutils.widgets.text("catalog", "gotyme")
dbutils.widgets.text("schema", "default")
dbutils.widgets.text("raw_path", "/Volumes/gotyme/default/raw")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
RAW_PATH = dbutils.widgets.get("raw_path")

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")

# COMMAND ----------

from pyspark.sql.types import (
    DateType, DecimalType, IntegerType, StringType, StructField, StructType, TimestampType,
)

# mobile is a string to preserve leading zeros
SCHEMAS = {
    "customer_raw": StructType([
        StructField("customer_id", IntegerType(), False),
        StructField("first_name", StringType()),
        StructField("last_name", StringType()),
        StructField("email", StringType()),
        StructField("mobile", StringType()),
        StructField("gender", StringType()),
        StructField("date_of_birth", DateType()),
        StructField("signup_date", DateType()),
    ]),
    "product_enrollments": StructType([
        StructField("product_id", IntegerType(), False),
        StructField("customer_id", IntegerType(), False),
        StructField("product_type", StringType()),
        StructField("enrollment_date", DateType()),
        StructField("limit", DecimalType(18, 2)),
    ]),
    "crm_interactions": StructType([
        StructField("interaction_id", IntegerType(), False),
        StructField("customer_id", IntegerType(), False),
        StructField("interaction_type", StringType()),
        StructField("interaction_date", DateType()),
    ]),
    "transaction_history": StructType([
        StructField("transaction_id", IntegerType(), False),
        StructField("product_id", IntegerType(), False),
        StructField("customer_id", IntegerType(), False),
        StructField("transaction_amount", DecimalType(18, 2)),
        StructField("closing_balance", DecimalType(18, 2)),
        StructField("transaction_date", TimestampType()),
    ]),
}

# COMMAND ----------

for table, schema in SCHEMAS.items():
    fqn = f"{CATALOG}.{SCHEMA}.{table}"

    if spark.catalog.tableExists(fqn) and spark.table(fqn).limit(1).count() > 0:
        print(f"SKIP  {fqn} already has data")
        continue

    df = (
        spark.read.format("csv")
        .option("header", "true")
        .option("sep", "|")
        .schema(schema)
        .load(f"{RAW_PATH}/{table}.csv")
    )
    df.write.mode("overwrite").saveAsTable(fqn)
    print(f"LOAD  {fqn}: {spark.table(fqn).count():,} rows")

# COMMAND ----------

display(spark.sql(f"""
    SELECT 'customer_raw' AS table_name, COUNT(*) AS row_count FROM {CATALOG}.{SCHEMA}.customer_raw
    UNION ALL
    SELECT 'product_enrollments', COUNT(*) FROM {CATALOG}.{SCHEMA}.product_enrollments
    UNION ALL
    SELECT 'crm_interactions', COUNT(*) FROM {CATALOG}.{SCHEMA}.crm_interactions
    UNION ALL
    SELECT 'transaction_history', COUNT(*) FROM {CATALOG}.{SCHEMA}.transaction_history
"""))
