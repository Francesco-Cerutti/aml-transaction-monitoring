# Databricks notebook source
# MAGIC %md
# MAGIC # Exploratory analysis
# MAGIC
# MAGIC ## 1. Overview
# MAGIC 1. How many transactions, distinct accounts and banks? 
# MAGIC 2. What share of transactions is laundering?
# MAGIC
# MAGIC ## 2. Time
# MAGIC 3. Period covered, days with few/no transactions? — [SQL: MIN/MAX, GROUP BY date]
# MAGIC 4. Transactions per day, global peaks? — [SQL + line chart]
# MAGIC 5. Day of week / hour: different pattern for laundering? — [SQL + chi-square test + bar chart of rates]
# MAGIC
# MAGIC ## 3. Amounts
# MAGIC 6. Distribution of amount_paid, licit vs laundering? — [PySpark percentile_approx + KS / Mann-Whitney test + log-scale histogram]
# MAGIC 7. Round amounts more frequent in laundering? — [SQL: amount % 1000 = 0 + chi-square test]
# MAGIC
# MAGIC ## 4. Currencies and payment formats
# MAGIC 8. Laundering rate per currency? — [SQL + confidence intervals + bar chart]
# MAGIC 9. Currency change → more laundering? — [SQL + chi-square test]
# MAGIC 10. Laundering by payment format? — [SQL + chi-square test + bar chart]
# MAGIC
# MAGIC ## 5. Banks
# MAGIC 11. Top banks by sent/received transactions? — [SQL: GROUP BY + ORDER BY + LIMIT]
# MAGIC 12. Same bank vs different banks? — [SQL: CASE WHEN + chi-square test]
# MAGIC
# MAGIC ## 6. Accounts
# MAGIC 13. Most active accounts (count, total amount)? — [SQL]
# MAGIC 14. Extreme average amount per transaction? — [SQL]
# MAGIC 15. Accounts that only send / only receive / both? — [SQL: FULL OUTER JOIN or EXCEPT/INTERSECT]
# MAGIC 16. Self-transfers: how many, which format? — [SQL]
# MAGIC
# MAGIC ## 7. Network and behaviour (feature ideas)
# MAGIC 17. Fan-out / fan-in? — [PySpark groupBy + countDistinct + log-scale distribution]
# MAGIC 18. Velocity, bursts? — [PySpark window with rangeBetween]
# MAGIC 19. Minutes between consecutive transactions? — [SQL window: LAG ... OVER (PARTITION BY ... ORDER BY ...)]
# MAGIC 20. Repeat laundering accounts? — [SQL]
# MAGIC Bonus: cycles A→B→C→A and star patterns — [NetworkX on a sample]
# MAGIC
# MAGIC → At the end of each section: "Feature for gold: ..."

# COMMAND ----------

# MAGIC %md
# MAGIC # Libraries
# MAGIC

# COMMAND ----------

df = spark.table("workspace.aml.silver_transactions")

# COMMAND ----------

import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
import matplotlib.pyplot as plt
import matplotlib.dates as mdates
from matplotlib.ticker import FuncFormatter
import pandas as pd


# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Overview
# MAGIC 1. How many transactions, distinct accounts and banks? 
# MAGIC 2. What share of transactions is laundering? — [SQL + 95% confidence interval]
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC WITH tx AS (
# MAGIC     SELECT * FROM workspace.aml.silver_transactions),
# MAGIC
# MAGIC banks AS (
# MAGIC     SELECT from_bank AS bank FROM tx
# MAGIC     UNION
# MAGIC     SELECT to_bank FROM tx
# MAGIC ),
# MAGIC accounts AS (
# MAGIC     SELECT from_bank_account AS account FROM tx
# MAGIC     UNION
# MAGIC     SELECT to_bank_account FROM tx
# MAGIC )
# MAGIC SELECT
# MAGIC     (SELECT COUNT(*) FROM tx)       AS n_transactions,
# MAGIC     (SELECT COUNT(*) FROM banks)    AS n_banks,
# MAGIC     (SELECT COUNT(*) FROM accounts) AS n_accounts

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH tx AS (SELECT * FROM workspace.aml.silver_transactions)
# MAGIC
# MAGIC SELECT SUM(is_laundering) AS total_laundering,
# MAGIC        AVG(is_laundering) AS avg_laundering
# MAGIC FROM tx

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Time
# MAGIC 3. Period covered, days with few/no transactions? — [SQL: MIN/MAX, GROUP BY date]
# MAGIC 4. Transactions per day, global peaks? — [SQL + line chart]
# MAGIC 5. Day of week / hour: different pattern for laundering? — [SQL + chi-square test + bar chart of rates]
# MAGIC

# COMMAND ----------

import matplotlib.pyplot as plt
from pyspark.sql import functions as F

# The laundering table
laundering = (spark.table("workspace.aml.silver_transactions")
                   .filter(F.col("is_laundering") == 1)
                   .orderBy("timestamp")
                   .toPandas())

# Laundering amounts over time
laund_amount = laundering["amount_paid"]
laund_time = laundering["timestamp"]

# Plot
plt.figure(figsize=(12, 2.5))
plt.scatter(laund_time, laund_amount, s=5, color="tab:red", alpha=0.5)
plt.yscale("log")
plt.title("Laundering transactions: amount over time")
plt.xlabel("Date and time")
plt.ylabel("Amount paid (log)")
plt.grid(alpha=0.3)
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC **Finding:** _to write_

# COMMAND ----------



import matplotlib.pyplot as plt
from pyspark.sql import functions as F

# Random sample of licit transactions (~1% ≈ 50k rows)
licit = (spark.table("workspace.aml.silver_transactions")
              .filter(F.col("is_laundering") == 0)
              .sample(fraction=0.01, seed=42)
              .orderBy("timestamp")
              .toPandas())

print(licit.shape)

# Plot
plt.figure(figsize=(12, 5))
plt.scatter(licit["timestamp"], licit["amount_paid"], s=3, color="tab:blue", alpha=0.3)
plt.yscale("log")
plt.title("Licit transactions (1% sample): amount over time")
plt.xlabel("Date and time")
plt.ylabel("Amount paid (log)")
plt.grid(alpha=0.3)
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC **Finding:** _to write_

# COMMAND ----------

import matplotlib.pyplot as plt
import matplotlib.dates as mdates
from pyspark.sql import functions as F

# Spark counts per hour, pandas gets only the small result
df = spark.table("workspace.aml.silver_transactions")
pdf = (df.groupBy(F.date_trunc("hour", "timestamp").alias("hour"))
         .agg(F.count("*").alias("n_tx"),
              F.sum("is_laundering").alias("n_laundering"))
         .orderBy("hour")
         .toPandas())

fig, ax = plt.subplots(figsize=(12, 5))

# Blue: all transactions (left axis)
ax.plot(pdf["hour"], pdf["n_tx"], color="tab:blue", label="All transactions")
ax.set_ylabel("All transactions", color="tab:blue")
ax.set_ylim(0, pdf["n_tx"].quantile(0.99) * 1.2)

# Red: laundering (right axis)
ax2 = ax.twinx()
ax2.plot(pdf["hour"], pdf["n_laundering"], color="tab:red", label="Laundering")
ax2.set_ylabel("Laundering", color="tab:red")
ax2.set_ylim(bottom=0)

ax.set_title("Transactions per hour: all vs laundering (left axis cut, highest peaks not shown)")
ax.set_xlabel("Date and time")
ax.xaxis.set_major_formatter(mdates.ConciseDateFormatter(mdates.AutoDateLocator()))

lines = ax.get_lines() + ax2.get_lines()
ax.legend(lines, [l.get_label() for l in lines], loc="upper right")
ax.grid(alpha=0.3)
fig.tight_layout()
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC **Finding:** _to write_

# COMMAND ----------

# Laundering rate by hour of day (0-23): the count alone follows the total volume
by_hour = pdf.groupby(pdf["hour"].dt.hour)[["n_tx", "n_laundering"]].sum()
by_hour["rate"] = by_hour["n_laundering"] / by_hour["n_tx"]
avg_rate = by_hour["n_laundering"].sum() / by_hour["n_tx"].sum()

fig, ax = plt.subplots(figsize=(12, 4))
ax.bar(by_hour.index, by_hour["rate"] * 100, color="tab:red", alpha=0.7)
ax.axhline(avg_rate * 100, color="black", linestyle="--", label="Overall rate")
ax.set_title("Laundering rate by hour of day")
ax.set_xlabel("Hour of day")
ax.set_ylabel("Laundering transactions (%)")
ax.set_xticks(range(24))
ax.legend()
ax.grid(alpha=0.3, axis="y")
fig.tight_layout()
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC **Finding:** _to write_
