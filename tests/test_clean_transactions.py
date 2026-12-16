"""Unit tests for the cleaning rules. They need only pandas: no RustFS, no PostgreSQL."""

import datetime
import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "app"))

from clean_transactions import TARGET_COLUMNS, clean_transactions  # noqa: E402

HEADER = ["STORE_ID", "STORE_LOCATION", "PRODUCT_CATEGORY", "PRODUCT_ID",
          "MRP", "CP", "DISCOUNT", "SP", "Date"]


def make_raw(rows):
    return pd.DataFrame(rows, columns=HEADER, dtype=str)


GOOD_ROW = ["YR7220", "New York", "Electronics", "12254943", "$31", "$20.77", "$1.86", "$29.14",
            "2019-11-26"]


def test_output_columns_and_types():
    clean, report = clean_transactions(make_raw([GOOD_ROW]))
    assert list(clean.columns) == TARGET_COLUMNS
    row = clean.iloc[0]
    assert row["mrp"] == 31.0 and row["sp"] == 29.14
    assert row["transaction_date"] == datetime.date(2019, 11, 26)
    assert report["rows_read"] == 1 and report["rows_written"] == 1


@pytest.mark.parametrize("dirty", ["New York(", "New York+", "New York ", " new  york!", "New York'"])
def test_store_location_special_characters_are_removed(dirty):
    row = GOOD_ROW.copy()
    row[1] = dirty
    clean, _ = clean_transactions(make_raw([row]))
    assert clean.loc[0, "store_location"] == "New York"


@pytest.mark.parametrize("dirty, expected", [("72619323C", "72619323C"), ("90774230]", "90774230"),
                                             ("12345678^", "12345678"), (" 12345678 ", "12345678")])
def test_product_id_is_normalised(dirty, expected):
    row = GOOD_ROW.copy()
    row[3] = dirty
    clean, _ = clean_transactions(make_raw([row]))
    assert clean.loc[0, "product_id"] == expected


def test_duplicates_are_removed():
    dirty_copy = GOOD_ROW.copy()
    dirty_copy[1] = "New York#"  # the same row after cleaning
    clean, report = clean_transactions(make_raw([GOOD_ROW, GOOD_ROW, dirty_copy]))
    assert len(clean) == 1
    assert report["rows_removed_exact_duplicates"] == 2


def test_missing_location_is_filled_from_same_store():
    other = GOOD_ROW.copy()
    other[3] = "11111111"
    other[1] = ""
    clean, _ = clean_transactions(make_raw([GOOD_ROW, other]))
    assert set(clean["store_location"]) == {"New York"}


def test_missing_category_becomes_unknown():
    row = GOOD_ROW.copy()
    row[2] = " "
    clean, _ = clean_transactions(make_raw([row]))
    assert clean.loc[0, "product_category"] == "Unknown"


def test_missing_selling_price_is_calculated():
    row = GOOD_ROW.copy()
    row[7] = ""
    clean, _ = clean_transactions(make_raw([row]))
    assert clean.loc[0, "sp"] == 29.14


def test_rows_with_unrecoverable_values_are_removed():
    no_cost = GOOD_ROW.copy()
    no_cost[5] = "abc"
    bad_date = GOOD_ROW.copy()
    bad_date[3] = "22222222"
    bad_date[8] = "not a date"
    bad_store = GOOD_ROW.copy()
    bad_store[0] = "??"
    clean, report = clean_transactions(make_raw([no_cost, bad_date, bad_store]))
    assert clean.empty
    assert report["rows_removed_missing_values"] == 3


def test_inconsistent_prices_are_removed():
    row = GOOD_ROW.copy()
    row[7] = "$10"  # SP is not MRP - DISCOUNT
    clean, report = clean_transactions(make_raw([row]))
    assert clean.empty
    assert report["rows_removed_invalid_prices"] == 1


def test_missing_input_column_fails():
    with pytest.raises(ValueError, match="misses columns"):
        clean_transactions(make_raw([GOOD_ROW]).drop(columns=["SP"]))
