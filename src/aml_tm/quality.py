"""Controlli di qualità sul silver. Ogni controllo restituisce una riga di report.

severity:
  - "error": se fallisce, la pipeline si ferma (dati inutilizzabili)
  - "warning": da guardare e documentare, la pipeline continua
"""
from dataclasses import dataclass, asdict
from typing import Iterable

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

KEY_COLUMNS = ["ts", "src_id", "dst_id", "amount_paid", "amount_received", "is_laundering"]

# Formati di pagamento attesi nei dati IBM. Se ne compaiono altri il controllo
# segnala un warning: aggiorna la lista dopo averli guardati, non prima.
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
    n = _count(df, F.col("ts").isNull() & F.col("timestamp_raw").isNotNull())
    return CheckResult("timestamp_parsabile", "error", n, total, n == 0,
                       "timestamp_raw presente ma non convertibile")


def check_positive_amounts(df: DataFrame) -> CheckResult:
    total = df.count()
    n = _count(df, (F.col("amount_paid") <= 0) | (F.col("amount_received") <= 0))
    return CheckResult("importi_positivi", "warning", n, total, n == 0)


def check_label_values(df: DataFrame) -> CheckResult:
    total = df.count()
    n = _count(df, ~F.col("is_laundering").isin(0, 1))
    return CheckResult("etichetta_0_1", "error", n, total, n == 0)


def check_duplicates(df: DataFrame) -> CheckResult:
    total = df.count()
    distinct = df.select("tx_id").distinct().count()
    n = total - distinct
    return CheckResult("righe_duplicate", "warning", n, total, n == 0,
                       "righe identiche su tutti i campi della transazione")


def check_payment_formats(df: DataFrame, expected=EXPECTED_PAYMENT_FORMATS) -> CheckResult:
    total = df.count()
    unexpected = [r[0] for r in df.select("payment_format").distinct().collect()
                  if r[0] not in expected]
    n = _count(df, ~F.col("payment_format").isin(*expected)) if unexpected else 0
    return CheckResult("formati_pagamento_attesi", "warning", n, total, not unexpected,
                       f"non attesi: {sorted(map(str, unexpected))}" if unexpected else "")


def check_same_currency_amounts(df: DataFrame, tolerance: float = 0.01) -> CheckResult:
    """Se la valuta è la stessa, importo pagato e ricevuto dovrebbero coincidere."""
    same = df.filter(F.col("payment_currency") == F.col("receiving_currency"))
    total = same.count()
    n = _count(same, F.abs(F.col("amount_paid") - F.col("amount_received")) > tolerance)
    return CheckResult("stessa_valuta_stesso_importo", "warning", n, total, n == 0)


def run_all(df: DataFrame) -> list[CheckResult]:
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
