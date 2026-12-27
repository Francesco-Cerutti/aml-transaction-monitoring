# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 04 · Gold
# MAGIC All the data that will feed the models.
# MAGIC
# MAGIC 1. Convert transactions to USD, find test in `04_clean_gold`
# MAGIC 2. Graph analysis

# COMMAND ----------

# MAGIC %md
# MAGIC # Libraries

# COMMAND ----------


import os
import sys

sys.path.append(os.path.abspath("../src"))

from pyspark.sql import functions as F
from aml_tm.gold_auxiliaries import (
    HI_SMALL_transactions_to_gold,
    HI_SMALL_accounts_to_gold,
    HI_SMALL_accounts_transactions_to_gold,
)

# COMMAND ----------

# MAGIC %md
# MAGIC # Cleaned transactions Gold
# MAGIC
# MAGIC a `delta-table` with amount in US Dollar

# COMMAND ----------

transactions = HI_SMALL_transactions_to_gold(spark.table("workspace.aml.silver_transactions"))
print(transactions.count())   # expected: 5,077,228

transactions.write.mode("overwrite").saveAsTable("workspace.aml.gold_transactions")

# COMMAND ----------

# MAGIC %md
# MAGIC # Cleaned accounts transactions Gold
# MAGIC

# COMMAND ----------

# ---------- 1. build ----------
accounts = HI_SMALL_accounts_to_gold(spark.table("workspace.aml.silver_accounts"))

# The key must be unique, otherwise the join would duplicate transactions
assert accounts.count() == accounts.select("bank_account").distinct().count(), "bank_account is not unique!"

accounts_transactions = HI_SMALL_accounts_transactions_to_gold(transactions, accounts)

# ---------- 2. checks before writing ----------
assert accounts_transactions.count() == transactions.count(), "Row count changed!"

no_owner = accounts_transactions.where(
    F.col("from_entity_id").isNull() | F.col("to_entity_id").isNull()).count()
assert no_owner == 0, f"{no_owner} transactions without owner!"

# ---------- 3. write ----------
target_table = "workspace.aml.gold_accounts_transactions"

(accounts_transactions.write.format("delta")
   .mode("overwrite")
   .option("overwriteSchema", "true")
   .saveAsTable(target_table))

# ---------- 4. read back and summary ----------
gold = spark.table(target_table)

display(gold.groupBy("transfer_type").agg(
    F.count("*").alias("n_transactions"),
    F.sum("is_laundering").alias("n_laundering"),
    F.round(F.avg("is_laundering") * 100, 4).alias("laundering_pct"),
))

# COMMAND ----------

# MAGIC %md
# MAGIC # Graph Gold
# MAGIC  
# MAGIC che tipo di dataset sara?
# MAGIC analisi di fan in fan out ?
# MAGIC
# MAGIC analisi che conosco io da aoil ?
# MAGIC
# MAGIC analisi di anomaly det che trovo online ?
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC
