import pytest

from aml_tm.schema import RAW_COLUMNS, rename_raw, to_silver

HEADER = ["Timestamp", "From Bank", "Account", "To Bank", "Account",
          "Amount Received", "Receiving Currency", "Amount Paid",
          "Payment Currency", "Payment Format", "Is Laundering"]


def raw_df(spark, rows):
    # nomi di colonna come nel CSV, inclusi i due "Account" duplicati
    return spark.createDataFrame(rows, [f"c{i}" for i in range(11)]).toDF(*HEADER)


def test_rename_raw_handles_duplicate_account_columns(spark):
    df = raw_df(spark, [("2022/09/01 00:20", "10", "8000EBD30", "10", "8000EBD30",
                         "3697.34", "US Dollar", "3697.34", "US Dollar", "Reinvestment", "0")])
    assert rename_raw(df).columns == RAW_COLUMNS


def test_rename_raw_rejects_wrong_column_count(spark):
    df = spark.createDataFrame([("a", "b")], ["x", "y"])
    with pytest.raises(ValueError):
        rename_raw(df)


def test_to_silver_types_ids_and_bad_values(spark):
    df = rename_raw(raw_df(spark, [
        ("2022/09/01 00:20", "10", "A1", "20", "B2", "100.5", "Euro", "100.5", "Euro", "Wire", "1"),
        ("not a date", "10", "A1", "20", "B2", "abc", "Euro", "100.5", "Euro", "Wire", "0"),
    ]))
    rows = to_silver(df).orderBy("is_laundering", ascending=False).collect()
    good, bad = rows
    assert good.ts is not None and good.ts.year == 2022 and good.ts.minute == 20
    assert good.amount_received == 100.5 and good.is_laundering == 1
    assert good.src_id == "10_A1" and good.dst_id == "20_B2"
    assert len(good.tx_id) == 64
    # valori non validi diventano NULL, non errori
    assert bad.ts is None and bad.amount_received is None


def test_same_account_number_in_different_banks_is_different_account(spark):
    df = rename_raw(raw_df(spark, [
        ("2022/09/01 00:20", "10", "A1", "20", "B2", "1", "Euro", "1", "Euro", "Wire", "0"),
        ("2022/09/01 00:20", "11", "A1", "20", "B2", "1", "Euro", "1", "Euro", "Wire", "0"),
    ]))
    assert to_silver(df).select("src_id").distinct().count() == 2
