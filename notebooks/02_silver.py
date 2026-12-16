# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver e controlli di qualità
# MAGIC Tipi corretti, identificativi univoci di conto (banca + conto) e di transazione,
# MAGIC controlli di qualità salvati in una tabella `dq_report` a ogni esecuzione.
# MAGIC Se un controllo di gravità `error` fallisce, il notebook si ferma prima di scrivere il silver.

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath("../src"))
from aml_tm.schema import to_silver
from aml_tm import quality as q
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "aml")
CATALOG, SCHEMA = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")

# COMMAND ----------

silver = to_silver(spark.table(f"{CATALOG}.{SCHEMA}.bronze_transactions"))
results = q.run_all(silver)

report = (
    spark.createDataFrame([r.as_dict() for r in results])
    .withColumn("run_at", F.current_timestamp())
)
report.write.mode("append").saveAsTable(f"{CATALOG}.{SCHEMA}.dq_report")
display(report)

# COMMAND ----------

errors = q.failed_errors(results)
if errors:
    raise ValueError(f"Controlli bloccanti falliti: {[e.check for e in errors]}")

# I duplicati esatti sono un warning: li togliamo e lo scriviamo nel README.
silver_clean = silver.dropDuplicates(["tx_id"])
silver_clean.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(
    f"{CATALOG}.{SCHEMA}.silver_transactions"
)
print(f"Righe in silver: {spark.table(f'{CATALOG}.{SCHEMA}.silver_transactions').count():,}")
