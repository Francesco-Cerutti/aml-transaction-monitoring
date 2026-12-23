# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
#dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC # 01 · Bronze
# MAGIC - Read the raw file (the IBM HI-Small CSV) as is, without cleaning or filtering it.
# MAGIC - Save it to a table (Delta on Databricks, Parquet or CSV locally).
# MAGIC - Add some technical columns, such as the upload date and the name of the source file.
# MAGIC - Check that the rows loaded are as many as those in the file and that the columns are as expected.
# MAGIC - Leave everything else to silver: types, dates, duplicates and nulls settle there

# COMMAND ----------

# MAGIC %md
# MAGIC # Libraries

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath("../src"))

from aml_tm.bronze_auxiliaries import rename_columns, add_aux_columns 
import pyspark
from delta import *
from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %md
# MAGIC # Read and Import
# MAGIC - Read the raw file (the IBM HI-Small CSV) as is, without cleaning or filtering it.
# MAGIC - Save it to a table (Delta on Databricks, Parquet or CSV locally).

# COMMAND ----------

source_path = "/Volumes/workspace/aml/raw/HI-Small_Trans.csv"
target_table = "workspace.aml.bronze_transactions"

# Read the raw CSV as-is: every column stays a string, types are cast in silver
df = spark.read.options(header=True, inferSchema=False).format("csv").load(source_path)

# Standardize column names and add technical columns
df = rename_columns(df)
df = add_aux_columns(df, source_path)

# Write to Delta, replacing data and schema
(df.write.format("delta")
   .mode("overwrite")
   .option("overwriteSchema", "true")
   .saveAsTable(target_table))

# Sanity checks: row count and column count must match
bronze = spark.table(target_table)
assert bronze.count() == df.count(), "Row count mismatch!"
assert len(bronze.columns) == 15, f"Unexpected columns: {bronze.columns}"

display(bronze.limit(10))

