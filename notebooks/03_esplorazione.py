# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Esplorazione in Spark SQL
# MAGIC Dieci domande da farsi prima di qualsiasi modello. Annota sotto ogni query cosa hai scoperto:
# MAGIC queste note diventano la sezione "Dati" del README.
# MAGIC
# MAGIC Le query usano `workspace.aml`: se hai cambiato catalogo o schema, cambia il nome qui sotto.

# COMMAND ----------

# MAGIC %sql
# MAGIC USE workspace.aml

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 1. Quante transazioni, quanti conti, quanto riciclaggio?
# MAGIC SELECT COUNT(*) AS transazioni,
# MAGIC        COUNT(DISTINCT src_id) AS conti_origine,
# MAGIC        COUNT(DISTINCT dst_id) AS conti_destinazione,
# MAGIC        SUM(is_laundering) AS riciclaggio,
# MAGIC        ROUND(COUNT(*) / SUM(is_laundering)) AS una_ogni
# MAGIC FROM silver_transactions

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 2. Che periodo coprono i dati, giorno per giorno?
# MAGIC SELECT DATE(ts) AS giorno, COUNT(*) AS transazioni, SUM(is_laundering) AS riciclaggio
# MAGIC FROM silver_transactions GROUP BY 1 ORDER BY 1

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 3. Formato di pagamento: dove si concentra il riciclaggio?
# MAGIC SELECT payment_format, COUNT(*) AS n, SUM(is_laundering) AS riciclaggio,
# MAGIC        ROUND(100 * AVG(is_laundering), 3) AS pct_riciclaggio
# MAGIC FROM silver_transactions GROUP BY 1 ORDER BY pct_riciclaggio DESC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 4. Valute: quali, e con che tasso di riciclaggio?
# MAGIC SELECT payment_currency, COUNT(*) AS n, ROUND(100 * AVG(is_laundering), 3) AS pct_riciclaggio
# MAGIC FROM silver_transactions GROUP BY 1 ORDER BY n DESC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 5. Cambio di valuta tra pagato e ricevuto: è un segnale?
# MAGIC SELECT payment_currency <> receiving_currency AS cambio_valuta,
# MAGIC        COUNT(*) AS n, ROUND(100 * AVG(is_laundering), 3) AS pct_riciclaggio
# MAGIC FROM silver_transactions GROUP BY 1

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 6. Distribuzione degli importi (in decili), lecito vs riciclaggio
# MAGIC SELECT is_laundering,
# MAGIC        percentile_approx(amount_paid, array(0.1, 0.25, 0.5, 0.75, 0.9, 0.99)) AS percentili
# MAGIC FROM silver_transactions GROUP BY 1

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 7. Ora del giorno: il riciclaggio ha orari diversi?
# MAGIC SELECT HOUR(ts) AS ora, COUNT(*) AS n, ROUND(100 * AVG(is_laundering), 3) AS pct_riciclaggio
# MAGIC FROM silver_transactions GROUP BY 1 ORDER BY 1

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 8. Transazioni dentro la stessa banca vs tra banche diverse
# MAGIC SELECT from_bank = to_bank AS stessa_banca, COUNT(*) AS n,
# MAGIC        ROUND(100 * AVG(is_laundering), 3) AS pct_riciclaggio
# MAGIC FROM silver_transactions GROUP BY 1

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 9. Conti più attivi in uscita: quanti destinatari distinti? (indizio di fan-out)
# MAGIC SELECT src_id, COUNT(*) AS transazioni, COUNT(DISTINCT dst_id) AS destinatari,
# MAGIC        MAX(is_laundering) AS ha_riciclaggio
# MAGIC FROM silver_transactions GROUP BY 1 ORDER BY destinatari DESC LIMIT 20

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 10. Con una window function: tempo (minuti) tra due transazioni consecutive dello stesso conto
# MAGIC WITH t AS (
# MAGIC   SELECT src_id, ts, is_laundering,
# MAGIC          (unix_timestamp(ts) - unix_timestamp(LAG(ts) OVER (PARTITION BY src_id ORDER BY ts))) / 60 AS minuti_dalla_precedente
# MAGIC   FROM silver_transactions
# MAGIC )
# MAGIC SELECT is_laundering, percentile_approx(minuti_dalla_precedente, array(0.1, 0.5, 0.9)) AS percentili_minuti
# MAGIC FROM t WHERE minuti_dalla_precedente IS NOT NULL GROUP BY 1

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Controlli di qualità dell'ultima esecuzione
# MAGIC SELECT * FROM dq_report WHERE run_at = (SELECT MAX(run_at) FROM dq_report) ORDER BY passed, severity
