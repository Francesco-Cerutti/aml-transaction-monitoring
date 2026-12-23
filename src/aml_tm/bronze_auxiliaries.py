from pyspark.sql import DataFrame
from pyspark.sql import functions as F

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

def rename_columns(df: DataFrame, columns: list[str] = RAW_COLUMNS) -> DataFrame:
    if len(df.columns) != len(columns):
        raise ValueError(
            f"Expected {len(columns)} columns, found {len(df.columns)}: {df.columns}"
        )
    return df.toDF(*columns)



def add_aux_columns(df: DataFrame, source_path: str) -> DataFrame:
    """Adds traceability technical columns to bronze."""
    return df.withColumns({
        "ingested_at": F.current_timestamp(),
        "source_file": F.lit(source_path),
        "row_id": F.monotonically_increasing_id(),
        "row_hash": F.sha2(F.concat_ws("||", *df.columns), 256), # because I use a 'withColumns' every op inside it looks the original df as a reference and sha2 works on the original df, ignoring the new column 'ingested_at' that makes the hash unique always
    })



    















