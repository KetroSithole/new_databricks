# Databricks notebook source
# MAGIC %md
# MAGIC # Run the whole pipeline
# MAGIC Executes load → staging → intermediate → gold → data quality checks in order.
# MAGIC Attach to any cluster with Unity Catalog access and press *Run all*.

# COMMAND ----------

dbutils.widgets.text("catalog", "gotyme")
dbutils.widgets.text("raw_path", "/Volumes/gotyme/default/raw")

CATALOG = dbutils.widgets.get("catalog")
RAW_PATH = dbutils.widgets.get("raw_path")

# COMMAND ----------

dbutils.notebook.run("00_load_raw", 0, {"catalog": CATALOG, "raw_path": RAW_PATH})

# COMMAND ----------

dbutils.notebook.run("01_staging", 0, {"catalog": CATALOG})

# COMMAND ----------

dbutils.notebook.run("02_intermediate", 0, {"catalog": CATALOG})

# COMMAND ----------

dbutils.notebook.run("03_customer_360", 0, {"catalog": CATALOG})

# COMMAND ----------

dbutils.notebook.run("04_data_quality_checks", 0, {"catalog": CATALOG})

# COMMAND ----------

print("Pipeline complete. Gold table:", f"{CATALOG}.marts.customer_360")
