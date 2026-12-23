# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 00 · Setup
# MAGIC Crea lo schema `aml` e il volume `raw` dove caricare il CSV di IBM.
# MAGIC
# MAGIC Nella Free Edition il catalogo predefinito si chiama di solito `workspace`.
# MAGIC Se il tuo ha un altro nome (lo vedi in **Catalog** nella barra a sinistra), cambialo nel widget qui sopra.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "aml")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.raw")
print(f"Pronto. Carica HI-Small_Trans.csv in /Volumes/{CATALOG}/{SCHEMA}/raw/")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Caricare il file
# MAGIC 1. Barra a sinistra: **Catalog** → `workspace` → `aml` → **Volumes** → `raw`
# MAGIC 2. **Upload to this volume** e scegli `HI-Small_Trans.csv`
# MAGIC 3. Esegui la cella sotto per controllare che ci sia

# COMMAND ----------

display(dbutils.fs.ls(f"/Volumes/{CATALOG}/{SCHEMA}/raw/"))
