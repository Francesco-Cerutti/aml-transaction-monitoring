# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
#dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC # 02 · Silver
# MAGIC The silver layer should:
# MAGIC
# MAGIC - Read from the bronze table, not the CSV.
# MAGIC - Cast types: convert timestamp_raw to a real timestamp (format yyyy/MM/dd HH:mm), amounts to double, and is_laundering to an integer (0/1).
# MAGIC - Build unique account IDs: the account number alone isn't unique across banks, so combine bank and account (e.g. from_bank_account).
# MAGIC - Handle duplicates: add a column with how many times each row_hash appears, then keep one row per row_hash.
# MAGIC - Run data quality checks: nulls in key columns, unparsed timestamps, zero or negative amounts, is_laundering values other than 0/1, and unexpected payment formats. If an "error" check fails, stop before writing the table.
# MAGIC - Keep only one ID column and save to silver_transactions.

# COMMAND ----------

# MAGIC %md
# MAGIC # Libraries

# COMMAND ----------

import os
import sys
import importlib
# Find the repo root from this notebook's path (.../repo/notebooks/02_silver)
nb_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
repo_root = "/Workspace" + os.path.dirname(os.path.dirname(nb_path))
src_path = os.path.join(repo_root, "src")

if src_path not in sys.path:
    sys.path.append(src_path)
importlib.invalidate_caches()

from pyspark.sql import functions as F
from aml_tm.silver_auxiliaries import HI_SMALL_transactions_to_silver, to_silver_flagged, cast_types, unique_account_ids, flag_duplicates, reordering
from aml_tm.silver_quality import silver_check, failed_errors

# COMMAND ----------

# MAGIC %md
# MAGIC # HI_SMALL_transactions_to_silver
# MAGIC Apply all silver transformations to the bronze table:
# MAGIC - **cast_types**: parse `timestamp_raw` into a real `timestamp`, amounts to double, `is_laundering` to int (null if a value is invalid)
# MAGIC - **unique_account_ids**: build global account IDs for sender and receiver (`bank_account`)
# MAGIC - **flag_duplicates**: add a `duplicate` column with how many times each row appears (based on `row_hash`)
# MAGIC - **to_silver**: all the steps above, then keep one row per `row_hash`; `duplicate` still tells how many copies there were

# COMMAND ----------

# MAGIC %md
# MAGIC ## Import
# MAGIC - Read from the bronze table, not the CSV.
# MAGIC - Cast types: convert timestamp_raw to a real timestamp (format yyyy/MM/dd HH:mm), amounts to double, and is_laundering to an integer (0/1).
# MAGIC
# MAGIC

# COMMAND ----------

df = spark.table("workspace.aml.bronze_transactions")

# COMMAND ----------

df = cast_types(df)
#display(df.head(2))


# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate unique account IDs
# MAGIC - Account numbers are only unique within a bank: the same number can appear at different banks and refer to different customers.
# MAGIC - Build a global account ID by combining bank and account number, e.g. `010_8000EBD30` (the bank code is a string, so leading zeros are kept).
# MAGIC - Apply the same rule to both sides of each transaction: `from_bank_account` (sender) and `to_bank_account` (receiver).
# MAGIC - Using one rule ensures an account gets the same ID whether it sends or receives money, so incoming and outgoing activity can be joined per account later (gold layer).

# COMMAND ----------

df = unique_account_ids(df)


# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ## Mark data and Quality check
# MAGIC
# MAGIC - Flag duplicates: add a column with how many times each row_hash appears. Here no row is removed yet, so they can be inspected below.
# MAGIC

# COMMAND ----------

df = flag_duplicates(df)
#display(df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Re-ordering column
# MAGIC give to te columns a new order
# MAGIC
# MAGIC
# MAGIC     

# COMMAND ----------

df = reordering(df)
#display(df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## To silver function

# COMMAND ----------

df = spark.table("workspace.aml.bronze_transactions")
df = to_silver_flagged(df)
#display(df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Quality checks
# MAGIC Count the rows that break each rule. Every check should return 0. A failed "error" check stops the notebook before the table is written, a "warning" only needs a review:
# MAGIC - **Nulls in key columns**: `timestamp`, `from_bank_account`, `to_bank_account`, amounts, `is_laundering`
# MAGIC - **Unparsed timestamps**: `timestamp` is null while `timestamp_raw` is not
# MAGIC - **Non-positive amounts**: `amount_paid` or `amount_received` ≤ 0
# MAGIC - **Invalid target**: `is_laundering` not in {0, 1}
# MAGIC - **Unexpected payment formats**: `payment_format` outside the allowed list

# COMMAND ----------

display(silver_check(df))

# COMMAND ----------

# MAGIC %md
# MAGIC there are 9 duplicates, let's analyze them

# COMMAND ----------


def duplicates(df):
    """Return the full rows whose row_hash appears more than once."""
    dups_count = df.groupBy("row_hash").count().filter(F.col("count") > 1)
    return df.join(dups_count, on="row_hash", how="left_semi").orderBy("row_hash")


dups = duplicates(df)
display(dups)

# COMMAND ----------

df = spark.table("workspace.aml.bronze_transactions")
df = HI_SMALL_transactions_to_silver(df)
results = silver_check(df)
display(results)

# COMMAND ----------

# Stop here if an "error" check failed: the silver table is not overwritten with bad data
errors = failed_errors(results)
if errors:
    raise ValueError(f"Data quality errors, silver not written: {errors}")

# COMMAND ----------

target_table = "workspace.aml.silver_transactions"

# Write to Delta, replacing data and schema
(df.write.format("delta")
   .mode("overwrite")
   .option("overwriteSchema", "true")
   .saveAsTable(target_table))

# Sanity check: row count must match the in-memory df
silver = spark.table(target_table)
assert silver.count() == df.count(), "Row count mismatch!"

display(silver.columns)

# COMMAND ----------

# MAGIC %md
# MAGIC # HI_SMALL_accounts_to_silver

# COMMAND ----------

# MAGIC %md
# MAGIC - cast : nnessuna coolonna deve cambiare type
# MAGIC - creo un id unico ??
# MAGIC - flaggo i duplicati
# MAGIC - riordino
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------

df = spark.table("workspace.aml.bronze_accounts")

# COMMAND ----------

display(df.limit(3))

# COMMAND ----------

ORDERED_ACCOUNT_COLUMNS = [
    # identifiers
    "row_id", "bank_account",
    # account and bank
    "bank_id", "account", "bank_name",
    # owner
    "entity_id", "entity_name",
    # quality / lineage
    "row_hash", "duplicate", "ingested_at", "source_file",
]

# COMMAND ----------

def _account_id(bank_col: str, account_col: str):
    """Global account ID = bank (no leading zeros) + '_' + account (null if either part is missing)."""
    bank = F.regexp_replace(F.col(bank_col), "^0+(?=.)", "")
    return F.concat(bank, F.lit("_"), F.col(account_col))
    

# COMMAND ----------


def HI_SMALL_accounts_to_silver(df):
    """Build the silver accounts: unique ID, column order, one row per row_hash."""
    df = df.withColumn("bank_account", _account_id("bank_id", "account"))
    df = flag_duplicates(df)
    df = reordering(df, ORDERED_ACCOUNT_COLUMNS)
    return df

df = HI_SMALL_accounts_to_silver(df)

# COMMAND ----------

df.where(F.col("duplicate") > 1).count() # no duplicates

# COMMAND ----------

display(df)

