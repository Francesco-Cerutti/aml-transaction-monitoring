# Run data quality checks: nulls in key columns, unparsed timestamps, zero or negative amounts,

"""Data quality checks on the silver table. Each check returns one report row.

severity:
  - "error": if it fails, the pipeline stops (data unusable)
  - "warning": review and document it, the pipeline continues
"""
from dataclasses import dataclass, asdict
from typing import Iterable

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

KEY_COLUMNS = ["timestamp", "from_bank_account", "to_bank_account",
               "amount_paid", "amount_received", "is_laundering"]

# Payment formats expected in the IBM data. Others raise a warning:
# update the list after reviewing them, not before.
EXPECTED_PAYMENT_FORMATS = {"ACH", "Bitcoin", "Cash", "Cheque", "Credit Card", "Reinvestment", "Wire"}


@dataclass
class CheckResult:
    check: str
    severity: str
    failed_rows: int
    total_rows: int
    passed: bool
    detail: str = ""

    def as_dict(self) -> dict:
        return asdict(self)


def _count(df: DataFrame, condition) -> int:
    return df.filter(condition).count()


def check_not_null(df: DataFrame, columns: Iterable[str] = KEY_COLUMNS) -> list[CheckResult]:
    total = df.count()
    results = []
    for c in columns:
        n = _count(df, F.col(c).isNull())
        results.append(CheckResult(f"not_null:{c}", "error", n, total, n == 0))
    return results


def check_unparsed_timestamps(df: DataFrame) -> CheckResult:
    total = df.count()
    n = _count(df, F.col("timestamp").isNull() & F.col("timestamp_raw").isNotNull())
    return CheckResult("timestamp_parsed", "error", n, total, n == 0,
                       "timestamp_raw present but not parsable")


def check_positive_amounts(df: DataFrame) -> CheckResult:
    total = df.count()
    n = _count(df, (F.col("amount_paid") <= 0) | (F.col("amount_received") <= 0))
    return CheckResult("positive_amounts", "warning", n, total, n == 0)


def check_label_values(df: DataFrame) -> CheckResult:
    total = df.count()
    n = _count(df, ~F.col("is_laundering").isin(0, 1))
    return CheckResult("label_0_1", "error", n, total, n == 0)


def check_duplicates(df: DataFrame) -> CheckResult:
    """Uses the 'duplicate' column from flag_duplicates: counts extra copies only."""
    total = df.count()
    distinct = df.select("row_hash").distinct().count()
    n = total - distinct
    return CheckResult("duplicate_rows", "warning", n, total, n == 0,
                       "rows identical on all original transaction fields")


def check_payment_formats(df: DataFrame, expected=EXPECTED_PAYMENT_FORMATS) -> CheckResult:
    total = df.count()
    unexpected = [r[0] for r in df.select("payment_format").distinct().collect()
                  if r[0] not in expected]
    n = _count(df, ~F.col("payment_format").isin(*expected)) if unexpected else 0
    return CheckResult("expected_payment_formats", "warning", n, total, not unexpected,
                       f"unexpected: {sorted(map(str, unexpected))}" if unexpected else "")


def check_same_currency_amounts(df: DataFrame, tolerance: float = 0.01) -> CheckResult:
    """If currencies match, amount paid and received should be equal."""
    same = df.filter(F.col("payment_currency") == F.col("receiving_currency"))
    total = same.count()
    n = _count(same, F.abs(F.col("amount_paid") - F.col("amount_received")) > tolerance)
    return CheckResult("same_currency_same_amount", "warning", n, total, n == 0)


def silver_check(df: DataFrame) -> list[CheckResult]:
    return [
        *check_not_null(df),
        check_unparsed_timestamps(df),
        check_positive_amounts(df),
        check_label_values(df),
        check_duplicates(df),
        check_payment_formats(df),
        check_same_currency_amounts(df),
    ]


def failed_errors(results: list[CheckResult]) -> list[CheckResult]:
    return [r for r in results if r.severity == "error" and not r.passed]














