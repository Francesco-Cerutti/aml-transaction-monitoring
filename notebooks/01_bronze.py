# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze
# MAGIC Il CSV entra così com'è in una tabella Delta: tutto come stringa, più due colonne di tracciamento.
# MAGIC Nessuna pulizia qui: se domani scopri un errore nella pulizia, puoi rifare il silver partendo dal bronze.

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath("../src"))
from aml_tm.schema import rename_raw
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "aml")
dbutils.widgets.text("file_name", "HI-Small_Trans.csv")
CATALOG, SCHEMA = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
PATH = f"/Volumes/{CATALOG}/{SCHEMA}/raw/{dbutils.widgets.get('file_name')}"

# COMMAND ----------

raw = (
    spark.read.option("header", True).option("inferSchema", False).csv(PATH)
)
bronze = (
    rename_raw(raw)
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_ingested_at", F.current_timestamp())
)
bronze.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(f"{CATALOG}.{SCHEMA}.bronze_transactions")

# COMMAND ----------

n = spark.table(f"{CATALOG}.{SCHEMA}.bronze_transactions").count()
print(f"Righe in bronze: {n:,}")  # attese circa 5 milioni per HI-Small
display(spark.table(f"{CATALOG}.{SCHEMA}.bronze_transactions").limit(10))
