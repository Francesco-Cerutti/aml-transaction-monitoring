import pytest

from aml_tm.bronze_auxiliaries import RAW_COLUMNS, rename_columns


def test_rename_columns_uses_our_names(spark):
    df = spark.createDataFrame([tuple("abcdefghijk")], [f"c{i}" for i in range(11)])
    assert rename_columns(df).columns == RAW_COLUMNS


def test_rename_columns_rejects_wrong_column_count(spark):
    with pytest.raises(ValueError):
        rename_columns(spark.createDataFrame([("a", "b")], ["x", "y"]))
