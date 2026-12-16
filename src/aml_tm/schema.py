"""Nomi delle colonne e conversione dei tipi per il dataset IBM AML (file *_Trans.csv)."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# Il CSV IBM ha 11 colonne e due intestazioni uguali ("Account"):
# le rinominiamo per posizione, così non dipendiamo dai nomi originali.
RAW_COLUMNS = [
    "timestamp_raw",
    "from_bank",
    "from_account",
    "to_bank",
    "to_account",
    "amount_received",
    "receiving_currency",
    "amount_paid",
    "payment_currency",
    "payment_format",
    "is_laundering",
]

TIMESTAMP_FORMAT = "yyyy/MM/dd HH:mm"


def rename_raw(df: DataFrame) -> DataFrame:
    """Rinomina le colonne del CSV grezzo per posizione."""
    if len(df.columns) != len(RAW_COLUMNS):
        raise ValueError(
            f"Attese {len(RAW_COLUMNS)} colonne, trovate {len(df.columns)}: {df.columns}"
        )
    return df.toDF(*RAW_COLUMNS)


def to_silver(df: DataFrame) -> DataFrame:
    """Da bronze (tutto stringa) a silver: tipi corretti, id conto univoci, id transazione.

    Usa try_cast / try_to_timestamp: un valore non valido diventa NULL invece di
    far fallire il job, e i controlli di qualità lo contano.
    """
    out = df.select(
        F.expr(f"try_to_timestamp(timestamp_raw, '{TIMESTAMP_FORMAT}')").alias("ts"),
        F.col("timestamp_raw"),
        F.trim("from_bank").alias("from_bank"),
        F.trim("from_account").alias("from_account"),
        F.trim("to_bank").alias("to_bank"),
        F.trim("to_account").alias("to_account"),
        F.expr("try_cast(amount_received AS DOUBLE)").alias("amount_received"),
        F.trim("receiving_currency").alias("receiving_currency"),
        F.expr("try_cast(amount_paid AS DOUBLE)").alias("amount_paid"),
        F.trim("payment_currency").alias("payment_currency"),
        F.trim("payment_format").alias("payment_format"),
        F.expr("try_cast(is_laundering AS INT)").alias("is_laundering"),
    )
    # Lo stesso numero di conto può esistere in banche diverse:
    # l'identificativo univoco è banca + conto.
    out = out.withColumn("src_id", F.concat_ws("_", "from_bank", "from_account"))
    out = out.withColumn("dst_id", F.concat_ws("_", "to_bank", "to_account"))
    out = out.withColumn(
        "tx_id",
        F.sha2(
            F.concat_ws(
                "|",
                "timestamp_raw", "src_id", "dst_id",
                F.col("amount_paid").cast("string"), "payment_currency",
                F.col("amount_received").cast("string"), "receiving_currency",
                "payment_format",
            ),
            256,
        ),
    )
    return out
