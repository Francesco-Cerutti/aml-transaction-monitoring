from test_silver import BAD, GOOD, OTHER, bronze

from aml_tm.quality import failed_errors, silver_check
from aml_tm.silver_auxiliaries import to_silver, to_silver_flagged


def test_clean_data_passes_every_check(spark):
    results = silver_check(to_silver(bronze(spark, [GOOD, OTHER])))
    assert all(r.passed for r in results), [r for r in results if not r.passed]
    assert failed_errors(results) == []


def test_bad_values_are_errors(spark):
    results = silver_check(to_silver(bronze(spark, [GOOD, BAD])))
    failed = {r.check for r in failed_errors(results)}
    assert failed == {"not_null:timestamp", "not_null:amount_paid", "not_null:amount_received",
                      "not_null:is_laundering", "timestamp_parsed"}


def test_label_outside_0_1_is_an_error(spark):
    wrong_label = GOOD[:10] + ("7",)
    results = silver_check(to_silver(bronze(spark, [GOOD, wrong_label])))
    assert [r.check for r in failed_errors(results)] == ["label_0_1"]


def test_duplicates_are_a_warning_and_do_not_stop_the_pipeline(spark):
    results = silver_check(to_silver_flagged(bronze(spark, [GOOD, GOOD, OTHER])))
    dups = next(r for r in results if r.check == "duplicate_rows")
    assert dups.failed_rows == 1 and not dups.passed
    assert failed_errors(results) == []
