from aml_tm.bronze_auxiliaries import RAW_COLUMNS, add_aux_columns
from aml_tm.silver_auxiliaries import cast_types, flag_duplicates, to_silver

GOOD = ("2022/09/01 00:20", "010", "A1", "020", "B2", "100.5", "Euro", "100.5", "Euro", "Wire", "0")
OTHER = ("2022/09/01 00:21", "011", "A1", "020", "B2", "50", "Euro", "50", "Euro", "Cash", "1")
BAD = ("not a date", "010", "A1", "020", "B2", "abc", "Euro", "xyz", "Euro", "Wire", "maybe")


def bronze(spark, rows):
    """Fake bronze table: all strings, plus the technical columns."""
    return add_aux_columns(spark.createDataFrame(rows, RAW_COLUMNS), "test.csv")


def test_cast_types_converts_valid_values(spark):
    df = cast_types(bronze(spark, [GOOD]))
    types = dict(df.dtypes)
    assert types["timestamp"] == "timestamp"
    assert types["amount_paid"] == types["amount_received"] == "double"
    assert types["is_laundering"] == "int"

    row = df.first()
    assert (row.timestamp.year, row.timestamp.month, row.timestamp.minute) == (2022, 9, 20)
    assert row.amount_paid == 100.5
    assert row.is_laundering == 0


def test_cast_types_turns_bad_values_into_null(spark):
    row = cast_types(bronze(spark, [BAD])).first()
    assert row.timestamp is None
    assert row.timestamp_raw == "not a date"  # the original value is still there
    assert row.amount_paid is None and row.amount_received is None
    assert row.is_laundering is None


def test_flag_duplicates_counts_copies_and_keeps_all_rows(spark):
    df = flag_duplicates(bronze(spark, [GOOD, GOOD, OTHER]))
    assert sorted(r.duplicate for r in df.collect()) == [1, 2, 2]


def test_to_silver_removes_copies_but_remembers_how_many(spark):
    rows = to_silver(bronze(spark, [GOOD, GOOD, OTHER])).collect()
    assert len(rows) == 2
    assert {r.payment_format: r.duplicate for r in rows} == {"Wire": 2, "Cash": 1}


def test_account_id_keeps_leading_zeros_and_separates_banks(spark):
    rows = to_silver(bronze(spark, [GOOD, OTHER])).collect()
    # same account number "A1", different banks
    assert {r.from_bank_account for r in rows} == {"010_A1", "011_A1"}
