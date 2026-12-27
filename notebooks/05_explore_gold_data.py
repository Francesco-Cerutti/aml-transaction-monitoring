# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Explore gold data
# MAGIC **Goal:** decide which features to build and which model to use to detect laundering.
# MAGIC
# MAGIC **Input:** `workspace.aml.gold_accounts_transactions`, one row per transaction (5,077,228 rows, 18 columns).
# MAGIC
# MAGIC **Path:** single transaction → account and owner → graph → decisions.
# MAGIC
# MAGIC **Rules for every section**
# MAGIC - Always show the number of transactions and of laundering cases next to each rate: a high rate on few cases means little.
# MAGIC - Write the *Finding* in one or two sentences before moving on.

# COMMAND ----------

# MAGIC %md
# MAGIC # 0. Setup
# MAGIC **To do**
# MAGIC - Import what you need and read the gold table.
# MAGIC - Check that rows and columns are the expected ones.

# COMMAND ----------

# MAGIC %md
# MAGIC # 1. Class imbalance and time split
# MAGIC **Question:** how rare is laundering, and is it stable over time?
# MAGIC
# MAGIC **To do**
# MAGIC - Compute the overall laundering rate. This is the baseline for every comparison below.
# MAGIC - Count transactions, laundering cases and laundering rate per day.
# MAGIC - Choose two cut dates that give about 60% / 20% / 20% of the transactions for train, validation and test, in time order.
# MAGIC - Check how many laundering cases fall in each part.
# MAGIC - Create a DataFrame with the train period only, and use it from section 2 on.
# MAGIC
# MAGIC *Hint: why would choosing features on the whole table make the test result too optimistic?*
# MAGIC
# MAGIC **Finding:** ...

# COMMAND ----------

# MAGIC %md
# MAGIC # Part A · Single transaction

# COMMAND ----------

# MAGIC %md
# MAGIC # 2. Payment format
# MAGIC **Question:** does laundering concentrate in some payment formats?
# MAGIC
# MAGIC **To do**
# MAGIC - For each `payment_format`: transactions, laundering cases, laundering rate, and share of all laundering cases.
# MAGIC - Compare each rate with the baseline of section 1.
# MAGIC - Repeat the table for `different_entity` transfers only: does the picture change?
# MAGIC
# MAGIC *Hint: the rate and the share answer two different questions. Which one is about precision, and which one about recall?*
# MAGIC
# MAGIC **Finding:** ...

# COMMAND ----------

# MAGIC %md
# MAGIC # 3. Amount
# MAGIC **Question:** do laundering transactions have different amounts?
# MAGIC
# MAGIC **To do**
# MAGIC - Compare the percentiles (10, 25, 50, 75, 90, 99) of `amount_paid_usd` for the two classes.
# MAGIC - Plot the two distributions on a log scale, normalized so that they can be compared.
# MAGIC - Split the amounts into bands and compute the laundering rate in each band.
# MAGIC - Check whether round amounts are more frequent in laundering.
# MAGIC
# MAGIC *Hint: amounts reach billions of USD, so avoid the mean.*
# MAGIC
# MAGIC **Finding:** ...

# COMMAND ----------

# MAGIC %md
# MAGIC # 4. Currency
# MAGIC **Question:** does the currency matter?
# MAGIC
# MAGIC **To do**
# MAGIC - Compute the laundering rate per `payment_currency`, with the counts.
# MAGIC - Check whether the differences remain within the same `payment_format`.
# MAGIC
# MAGIC *Already known: currency exchanges have 0 laundering cases, probably an effect of the simulator. Do not repeat it, list it among the limits in section 12.*
# MAGIC
# MAGIC **Finding:** ...

# COMMAND ----------

# MAGIC %md
# MAGIC # 5. Time
# MAGIC **Question:** are there hours with more laundering?
# MAGIC
# MAGIC **To do**
# MAGIC - Compute transactions and laundering rate per hour of the day.
# MAGIC - Do the same for weekdays and weekends.
# MAGIC - When a rate rises, check the reason: more laundering cases, or fewer normal transactions?
# MAGIC
# MAGIC *Hint: the data covers only a few days. How much can you trust a weekly pattern?*
# MAGIC
# MAGIC **Finding:** ...

# COMMAND ----------

# MAGIC %md
# MAGIC # Part B · Account and owner

# COMMAND ----------

# MAGIC %md
# MAGIC # 6. Fan-out and fan-in
# MAGIC **Question:** do accounts involved in laundering have more counterparties?
# MAGIC
# MAGIC **To do**
# MAGIC - For each sending account: number of transactions and of distinct receivers (fan-out).
# MAGIC - For each receiving account: number of transactions and of distinct senders (fan-in).
# MAGIC - Compare accounts with at least one laundering transaction and accounts with none, using median and high percentiles.
# MAGIC - Repeat by owner, with `entity_id` instead of `bank_account`.
# MAGIC
# MAGIC *Hint: decide first what to do with `same_account` transfers. Are they real counterparties?*
# MAGIC
# MAGIC *Careful: "this account has laundered" is useful to compare groups here, but it comes from the target, so it can never be a feature.*
# MAGIC
# MAGIC **Finding:** ...

# COMMAND ----------

# MAGIC %md
# MAGIC # 7. Volumes and pass-through
# MAGIC **Question:** do some accounts only let the money pass through?
# MAGIC
# MAGIC **To do**
# MAGIC - For each account: total received and total sent in USD.
# MAGIC - Build a measure of how close the two totals are, and handle accounts that only send or only receive.
# MAGIC - Compare the measure between the two groups of section 6.
# MAGIC
# MAGIC **Finding:** ...

# COMMAND ----------

# MAGIC %md
# MAGIC # 8. Speed
# MAGIC **Question:** does laundered money move faster?
# MAGIC
# MAGIC **To do**
# MAGIC - For each account, compute the time between one outgoing transaction and the previous one.
# MAGIC - Compute the time between receiving money and sending it again.
# MAGIC - Compare the two classes with percentiles.
# MAGIC
# MAGIC *Hint: you need a window function. Timestamps are precise to the minute, so think about ties.*
# MAGIC
# MAGIC **Finding:** ...

# COMMAND ----------

# MAGIC %md
# MAGIC # 9. Features without looking at the future
# MAGIC **Question:** which account features could you really compute when a transaction arrives?
# MAGIC
# MAGIC **To do**
# MAGIC - Rewrite one feature of section 6 or 7 using only the transactions before the current one.
# MAGIC - Compare it with the version computed on the whole period: does it still separate the two classes?
# MAGIC - Decide the length of the time window (for example 1 day or 3 days) and explain why.
# MAGIC
# MAGIC *Hint: what does the feature look like on the first day, when there is no history?*
# MAGIC
# MAGIC **Finding:** ...

# COMMAND ----------

# MAGIC %md
# MAGIC # Part C · Graph

# COMMAND ----------

# MAGIC %md
# MAGIC # 10. Chains and cycles
# MAGIC **Question:** does the money follow recognizable paths between accounts?
# MAGIC
# MAGIC Accounts are the nodes, transactions are the directed edges.
# MAGIC
# MAGIC **To do**
# MAGIC - Remove `same_account` transfers and explain why.
# MAGIC - Find the simplest cycle: A pays B, then B pays A. Compare its laundering rate with the baseline.
# MAGIC - Find two-step chains: A pays B, then B pays C within a short time and with a similar amount.
# MAGIC - Before each join, estimate how many rows it can produce.
# MAGIC
# MAGIC *Hint: the largest accounts can make the join explode. A time limit helps.*
# MAGIC
# MAGIC **Finding:** ...

# COMMAND ----------

# MAGIC %md
# MAGIC # 11. Known laundering patterns
# MAGIC **Question:** which schemes are in the data, and would your features see them?
# MAGIC
# MAGIC **To do**
# MAGIC - Read `HI-Small_Patterns.txt` from the raw volume and count the attempts per scheme.
# MAGIC - For each scheme, write which feature of sections 6-10 could detect it.
# MAGIC - Mark the schemes that no feature covers.
# MAGIC
# MAGIC *Careful: this file is for analysis only, never an input of the model.*
# MAGIC
# MAGIC **Finding:** ...

# COMMAND ----------

# MAGIC %md
# MAGIC # 11.1 WeirdFlows: build the flow feature
# MAGIC **Question:** can the flow of money from A to B, intermediaries included, show unusual behaviour?
# MAGIC
# MAGIC Method from [WeirdFlows](https://arxiv.org/abs/2503.15896). The weight of a path is its smallest amount; the flow from A to B is the sum over all its paths. A flow is anomalous when it moves far from its moving average.
# MAGIC
# MAGIC **To do**
# MAGIC - Choose the nodes (account or owner) and the period (one day, or a few hours). The paper uses weeks, but here there are only about 10 days.
# MAGIC - Before building anything, count how many A-B pairs appear in more than one period. Without history there is no moving average.
# MAGIC - Build one graph per period, summing the amounts of each A-B edge.
# MAGIC - Compute the flow with paths of at most 2 transfers, then try 3. Only for pairs that have a real transaction.
# MAGIC - For each pair, compute the moving average of the previous periods, simple and exponential. Decide whether a period with no flow counts as 0.
# MAGIC - Feature: percentage difference between the current flow and that average. Attach it to each transaction.
# MAGIC - Decide what to do in the first days and with new pairs, where the average does not exist.
# MAGIC
# MAGIC *Hint: at 10:00 you do not know the transactions of 18:00. Where must the current period end?*
# MAGIC
# MAGIC *Hint: in A → C → B the laundering transactions are A → C and C → B. Does the A-B flow reach them?*
# MAGIC
# MAGIC **Finding:** ...

# COMMAND ----------

# MAGIC %md
# MAGIC # 11.2 WeirdFlows: validate it with the labels
# MAGIC **Question:** does the flow feature really find laundering? The paper has no labels and no metrics, here `is_laundering` can answer.
# MAGIC
# MAGIC **To do**
# MAGIC - Coverage: how many transactions, and how many laundering cases, have a value for the feature?
# MAGIC - Alone: use the size of the difference as a score, with no training. Choose period, path length and type of average on train, then measure PR-AUC on validation.
# MAGIC - Compare it with the laundering rate of the same transactions, which is the PR-AUC of a random score.
# MAGIC - Check separately flows above and below the average, and direct flows against flows through intermediaries.
# MAGIC - After section 13: train XGBoost with and without this feature, same rows and same parameters, and compare PR-AUC on validation.
# MAGIC - Use the test period only once, at the very end.
# MAGIC - Write in advance which result would make you keep the feature.
# MAGIC
# MAGIC *Next step: if history is too short here, try a dataset that covers a longer period.*
# MAGIC
# MAGIC **Finding:** ...

# COMMAND ----------

# MAGIC %md
# MAGIC # Part D · Decisions

# COMMAND ----------

# MAGIC %md
# MAGIC # 12. Features and limits
# MAGIC **To do**
# MAGIC - Fill in the table, one row per candidate feature. Also write down the ones you reject.
# MAGIC - List the limits of the data: effects of the simulator, few days, very large owners.
# MAGIC
# MAGIC | Feature | Level (transaction / account / graph) | What I saw | Known at transaction time? | Keep? |
# MAGIC |---|---|---|---|---|
# MAGIC | ... | ... | ... | ... | ... |
# MAGIC
# MAGIC **Limits:** ...

# COMMAND ----------

# MAGIC %md
# MAGIC # 13. Model
# MAGIC **To do**
# MAGIC - Choose the main metric and explain why accuracy is useless here.
# MAGIC - Write the score of a random model on that metric. *Hint: look at section 1.*
# MAGIC - Define a simple baseline: one or two rules taken from your findings.
# MAGIC - Choose the first model and explain why it suits these features. Starting proposal: gradient boosting.
# MAGIC - Decide how to handle the class imbalance.
# MAGIC - Write what result would justify moving to a graph model.
# MAGIC
# MAGIC **Decision:** ...
