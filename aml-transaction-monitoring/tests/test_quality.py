from aml_tm import quality as q
from aml_tm.schema import RAW_COLUMNS, rename_raw, to_silver


def silver(spark, rows):
    return to_silver(rename_raw(spark.createDataFrame(rows, RAW_COLUMNS)))


GOOD = ("2022/09/01 00:20", "10", "A1", "20", "B2", "100", "Euro", "100", "Euro", "Wire", "0")


def by_name(results):
    return {r.check: r for r in results}


def test_clean_data_passes_every_check(spark):
    df = silver(spark, [GOOD, GOOD[:2] + ("A9",) + GOOD[3:]])
    results = q.run_all(df)
    assert all(r.passed for r in results), [r for r in results if not r.passed]
    assert q.failed_errors(results) == []


def test_detects_bad_timestamp_and_label(spark):
    bad = ("31-12-2022",) + GOOD[1:10] + ("7",)
    r = by_name(q.run_all(silver(spark, [GOOD, bad])))
    assert r["timestamp_parsabile"].failed_rows == 1
    assert r["etichetta_0_1"].failed_rows == 1
    assert {x.check for x in q.failed_errors(list(r.values()))} >= {"timestamp_parsabile", "etichetta_0_1"}


def test_detects_duplicates_and_negative_amounts(spark):
    neg = GOOD[:5] + ("-5",) + GOOD[6:]
    r = by_name(q.run_all(silver(spark, [GOOD, GOOD, neg])))
    assert r["righe_duplicate"].failed_rows == 1
    assert r["importi_positivi"].failed_rows == 1
    assert r["righe_duplicate"].severity == "warning"


def test_detects_unexpected_payment_format_and_amount_mismatch(spark):
    odd = GOOD[:9] + ("Carrier Pigeon",) + GOOD[10:]
    mismatch = GOOD[:5] + ("90",) + GOOD[6:]
    r = by_name(q.run_all(silver(spark, [GOOD, odd, mismatch])))
    assert r["formati_pagamento_attesi"].failed_rows == 1
    assert "Carrier Pigeon" in r["formati_pagamento_attesi"].detail
    assert r["stessa_valuta_stesso_importo"].failed_rows == 1
