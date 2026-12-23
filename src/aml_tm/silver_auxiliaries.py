from pyspark.sql import DataFrame
from pyspark.sql import functions as F

TIMESTAMP_FORMAT = "yyyy/MM/dd HH:mm"
ORDERED_COLUMNS = [
    # identifiers
    "row_id",
    "row_hash",
    # when
    "timestamp",
    "timestamp_raw",
    # who
    "from_bank_account",
    "from_bank",
    "from_account",
    "to_bank_account",
    "to_bank",
    "to_account",
    # how much
    "amount_paid",
    "payment_currency",
    "amount_received",
    "receiving_currency",
    # how
    "payment_format",
    # target
    "is_laundering",
    # quality / lineage
    "duplicate",
    "ingested_at",
    "source_file",
]

# Cast types: parse timestamp_raw (string, format yyyy/MM/dd HH:mm) into a real timestamp.
def cast_types(df: DataFrame) -> DataFrame:
    """Add a 'timestamp' column parsed from timestamp_raw (null if the format doesn't match)."""
    return df.withColumn(
        "timestamp",
        F.expr(f"try_to_timestamp(timestamp_raw, '{TIMESTAMP_FORMAT}')"),
    )

# Build unique account IDs: the account number alone isn't unique across banks, so combine bank and account.
def _account_id(bank_col: str, account_col: str):
    """Global account ID = bank + '_' + account (null if either part is missing)."""
    return F.concat(F.col(bank_col).cast("string"), F.lit("_"), F.col(account_col))

def unique_account_ids(df: DataFrame) -> DataFrame:
    """Add unique account IDs for sender and receiver, using the same rule."""
    return df.withColumns({
        "from_bank_account": _account_id("from_bank", "from_account"),
        "to_bank_account": _account_id("to_bank", "to_account"),
    })


# Flag duplicates without removing them: add a column with how many times each row_hash appears.
def flag_duplicates(df: DataFrame) -> DataFrame:
    """Add a 'duplicate' column with the number of times each row_hash appears."""
    dups_count = df.groupBy("row_hash").count().withColumnRenamed("count", "duplicate")
    return df.join(dups_count, on="row_hash", how="left")

# I rearrange the columns
def reordering(df, ordered = ORDERED_COLUMNS):
    return df.select(*ordered)



def to_silver_flagged(df: DataFrame) -> DataFrame:
    """Apply all silver transformations in order without duplicates eliminations"""
    df = cast_types(df)
    df = unique_account_ids(df)
    df = flag_duplicates(df)
    df = reordering(df)
    return df

def to_silver(df: DataFrame) -> DataFrame:
    """Apply all silver transformations, then keep one row per row_hash.
    'duplicate' keeps the number of copies found before removal.
    """
    df = to_silver_flagged(df)
    return df.dropDuplicates(["row_hash"])


