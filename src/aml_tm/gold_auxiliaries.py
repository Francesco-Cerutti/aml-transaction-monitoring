"""Gold layer: USD amounts, date cut, account owners and final columns."""
import pandas as pd
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

# From 11 September 2022 on, the simulator generates mostly laundering.
CUTOFF_DATE = "2022-09-11"

# Columns needed only by silver or by the conversion, not by the analysis.
COLUMNS_TO_DROP = [
    "row_hash",
    "duplicate",
    "timestamp_raw",
    "ingested_at",
    "source_file",
    "from_account",
    "to_account",
    "amount_paid",
    "amount_received",
    "amount_received_usd",
    "amount_mismatch",
]

# Accounts: the join key and the owner. Technical columns are left out, and so are
# bank_id and account, already included in bank_account.
ACCOUNT_COLUMNS = ["bank_account", "bank_name", "entity_id", "entity_name"]

# Final columns of the transactions joined with the owners.
ORDERED_JOINED_COLUMNS = [
    # transaction
    "row_id", "timestamp",
    # sender
    "from_entity_id", "from_entity_name", "from_bank_account", "from_bank", "from_bank_name",
    # receiver
    "to_entity_id", "to_entity_name", "to_bank_account", "to_bank", "to_bank_name",
    # amount and method
    "amount_paid_usd", "payment_currency", "receiving_currency", "payment_format",
    # relation
    "transfer_type",
    # target
    "is_laundering",
]


# ---------- exchange rates ----------

def find_the_rate(df: DataFrame) -> pd.DataFrame:
    """Return one USD rate per currency (US Dollar excluded)."""
    # USD received: the other currency is the one paid
    usd_received = (df
        .where((F.col("payment_currency") != "US Dollar")
               & (F.col("receiving_currency") == "US Dollar")
               & (F.col("amount_received") > 100))
        .select(F.col("payment_currency").alias("currency"),
                (F.col("amount_received") / F.col("amount_paid")).alias("usd_per_unit")))

    # USD paid: the other currency is the one received
    usd_paid = (df
        .where((F.col("payment_currency") == "US Dollar")
               & (F.col("receiving_currency") != "US Dollar")
               & (F.col("amount_paid") > 100))
        .select(F.col("receiving_currency").alias("currency"),
                (F.col("amount_paid") / F.col("amount_received")).alias("usd_per_unit")))

    # amounts are rounded, so rates differ slightly: the median gives one per currency
    rates_df = (usd_received.union(usd_paid)
        .groupBy("currency")
        .agg(F.median("usd_per_unit").alias("usd_per_unit")))

    return rates_df.toPandas()


def conversion_rates_extrapolation(df: DataFrame) -> dict:
    """Return a dictionary {currency: USD rate} with all the currencies.

    Raises:
        ValueError: if a currency is never exchanged with US Dollar, because
            its amounts would silently become null.
    """
    # find the currencies
    currencies = (df.select("payment_currency")
        .union(df.select("receiving_currency"))
        .distinct()
        .toPandas()["payment_currency"].tolist())

    dict_rates = dict.fromkeys(currencies)   # None = rate not found
    dict_rates["US Dollar"] = 1.0

    # fill in the rates
    rates_pdf = find_the_rate(df)
    dict_rates.update(zip(rates_pdf["currency"], rates_pdf["usd_per_unit"]))

    missing = [currency for currency, rate in dict_rates.items() if rate is None]
    if missing:
        raise ValueError(f"No USD rate found for: {missing}")

    return dict_rates


# ---------- conversion ----------

def convert_amount(amount: Column, currency: Column, dict_rates: dict) -> Column:
    """Return a column with the amounts converted to USD."""
    # Python dict -> Spark map: currency -> rate
    rate_map = F.create_map(*[F.lit(x) for pair in dict_rates.items() for x in pair])
    rate = rate_map[currency]   # the rate of each transaction

    return F.round(amount * rate, 2)


def calc_amount_mismatch() -> Column:
    """Return a column: the absolute difference in USD between the two amounts."""
    return F.round(F.abs(F.col("amount_paid_usd") - F.col("amount_received_usd")), 2)


def amount_mismatch(df: DataFrame) -> DataFrame:
    """Add amount_mismatch: the absolute difference in USD between the two
    amounts. Small values are expected, because the rates are estimated
    from rounded amounts."""
    return df.withColumn("amount_mismatch", calc_amount_mismatch())


def conversion(df: DataFrame, dict_rates: dict) -> DataFrame:
    """Add the transaction amounts in US Dollars and their mismatch.

    Adds amount_paid_usd and amount_received_usd, rounded to 2 decimals, and
    amount_mismatch, their absolute difference. No row or column is removed.
    amount_paid_usd is the reference amount for the analysis.

    Args:
        df: silver transactions, one row per transaction.
        dict_rates: USD value of one unit of each currency (US Dollar = 1.0).

    Returns:
        The same transactions, with the three new columns.
    """
    df = df.withColumns({
        "amount_paid_usd":     convert_amount(F.col("amount_paid"), F.col("payment_currency"), dict_rates),
        "amount_received_usd": convert_amount(F.col("amount_received"), F.col("receiving_currency"), dict_rates),
    })
    return amount_mismatch(df)


# ---------- cut and clean ----------

def cut_after_10sept(df: DataFrame) -> DataFrame:
    """Keep only the transactions up to 10 September 2022 included."""
    return df.where(F.col("timestamp") < CUTOFF_DATE)


def clean(df: DataFrame) -> DataFrame:
    """Drop the technical columns and the ones replaced by amount_paid_usd."""
    return df.drop(*COLUMNS_TO_DROP)


# ---------- account owners ----------

def add_owner(transactions: DataFrame, accounts: DataFrame, side: str) -> DataFrame:
    """Add bank name and owner of one side of the transaction ('from' or 'to')."""
    owners = accounts.withColumnsRenamed({
        "bank_account": f"{side}_bank_account",
        "bank_name":    f"{side}_bank_name",
        "entity_id":    f"{side}_entity_id",
        "entity_name":  f"{side}_entity_name",
    })
    return transactions.join(owners, on=f"{side}_bank_account", how="left")


def join_accounts(transactions: DataFrame, accounts: DataFrame) -> DataFrame:
    """Add the owner of both the sending and the receiving account.

    Left joins: a transaction whose account has no owner is kept, with nulls.
    """
    df = add_owner(transactions, accounts, "from")
    return add_owner(df, accounts, "to")


def add_transfer_type(df: DataFrame) -> DataFrame:
    """Classify each transaction by the relation between sender and receiver.

    same_account: same account on both sides.
    same_entity: two different accounts of the same owner.
    different_entity: two different owners.
    """
    return df.withColumn("transfer_type",
        F.when(F.col("from_bank_account") == F.col("to_bank_account"), "same_account")
         .when(F.col("from_entity_id") == F.col("to_entity_id"), "same_entity")
         .otherwise("different_entity"))


# ---------- pipelines ----------

def HI_SMALL_transactions_to_gold(df: DataFrame) -> DataFrame:
    """Build the gold transactions from the silver ones.

    Steps:
        1. Estimate one USD rate per currency from the transactions that
           have US Dollar on one side.
        2. Convert the amounts to USD.
        3. Remove the transactions after 10 September 2022.
        4. Drop the columns not needed by the analysis.

    Args:
        df: silver transactions, one row per transaction.

    Returns:
        The transactions up to the cut-off date, with amount_paid_usd.
    """
    dict_rates = conversion_rates_extrapolation(df)
    df = conversion(df, dict_rates)
    df = cut_after_10sept(df)
    return clean(df)


def HI_SMALL_accounts_to_gold(df: DataFrame) -> DataFrame:
    """Keep only the join key and the owner of each silver account."""
    return df.select(*ACCOUNT_COLUMNS)


def HI_SMALL_accounts_transactions_to_gold(transactions: DataFrame, accounts: DataFrame) -> DataFrame:
    """Join the gold transactions with the owners of both accounts.

    Steps:
        1. Add the owner of the sending and of the receiving account.
        2. Add transfer_type.
        3. Order the columns.

    Args:
        transactions: gold transactions, one row per transaction.
        accounts: gold accounts, one row per bank_account. If the key is not
            unique, the join duplicates transactions.

    Returns:
        The same transactions, one row each, with the columns in
        ORDERED_JOINED_COLUMNS.
    """
    df = join_accounts(transactions, accounts)
    df = add_transfer_type(df)
    return df.select(*ORDERED_JOINED_COLUMNS)
