"""Unit tests for CSV parsing and silver cleaning rules (no emulators needed)."""

import pytest

from app.pipeline.bronze import parse_csv, safe_filename
from app.pipeline.gold import build_gold
from app.pipeline.silver import REQUIRED_COLUMNS, build_silver, clean_row

GOOD = {
    "Date": "2023-01-01", "Product_ID": "p001", "Base_Sales": "65", "Marketing_Campaign": "TV",
    "Marketing_Effect": "1.2", "Seasonal_Trend": "Spring", "Seasonal_Effect": "1.0", "Price": "50",
    "Discount": "0.1", "Competitor_Price": "45", "Stock_Availability": "100",
    "Public_Holiday": "False", "Demand": "1000",
}


def as_rows(*dicts):
    return [[d[c] for c in REQUIRED_COLUMNS] for d in dicts]


def test_parse_csv_ok():
    header, rows = parse_csv(b"\xef\xbb\xbfa,b\n1,2\n\n3,4\n")  # BOM + blank line
    assert header == ["a", "b"]
    assert rows == [["1", "2"], ["3", "4"]]


@pytest.mark.parametrize("data, message", [
    (b"", "no header"),
    (b"a,b\n", "no data rows"),
    (b"a,a\n1,2\n", "duplicate column"),
    (b"a,\n1,2\n", "empty column name"),
    (b"\xff\xfe\x00bad", "UTF-8"),
])
def test_parse_csv_rejects(data, message):
    with pytest.raises(ValueError, match=message):
        parse_csv(data)


def test_safe_filename():
    assert safe_filename("../../etc/passwd") == "passwd"
    assert safe_filename("C:\\Users\\x\\my file.csv") == "my_file.csv"
    assert safe_filename("") == "upload.csv"


def test_clean_row_types_and_derived_columns():
    rec = clean_row(1, GOOD)
    assert rec["product_id"] == "P001"
    assert rec["demand"] == 1000 and isinstance(rec["demand"], int)
    assert rec["public_holiday"] is False
    assert rec["year_month"] == "2023-01"
    assert rec["final_price"] == 45.0
    assert rec["price_gap_vs_competitor"] == 0.0


@pytest.mark.parametrize("field, value, message", [
    ("Price", "-5", "price must be > 0"),
    ("Discount", "1.5", "discount"),
    ("Date", "2023-13-40", "month"),
    ("Demand", "abc", "could not convert"),
    ("Marketing_Campaign", "Billboard", "unknown campaign"),
    ("Seasonal_Trend", "Monsoon", "unknown season"),
    ("Public_Holiday", "Maybe", "not a boolean"),
    ("Stock_Availability", "-1", "negative"),
])
def test_clean_row_rejects(field, value, message):
    with pytest.raises(ValueError, match=message):
        clean_row(1, {**GOOD, field: value})


def test_build_silver_dedupes_and_flags_ragged_rows():
    rows = as_rows(GOOD, GOOD, {**GOOD, "Price": "0"}) + [["2023-01-01", "P001"]]
    clean, rejected = build_silver(REQUIRED_COLUMNS, rows)
    assert len(clean) == 1
    assert [r["reason"] for r in rejected] == [
        "duplicate row",
        "ValueError: price must be > 0",
        "column count does not match header",
    ]


def test_build_silver_requires_columns():
    with pytest.raises(ValueError, match="missing required columns"):
        build_silver(["a", "b"], [["1", "2"]])


def test_build_gold_aggregates_per_product_month():
    rows = as_rows(
        GOOD,
        {**GOOD, "Date": "2023-01-15", "Demand": "3000", "Public_Holiday": "True"},
        {**GOOD, "Date": "2023-02-01"},
        {**GOOD, "Product_ID": "P002"},
    )
    clean, _ = build_silver(REQUIRED_COLUMNS, rows)
    gold = {d["id"]: d for d in build_gold("u1", clean)}
    assert set(gold) == {"u1_P001_2023-01", "u1_P001_2023-02", "u1_P002_2023-01"}
    jan = gold["u1_P001_2023-01"]
    assert jan["row_count"] == 2
    assert jan["total_demand"] == 4000
    assert jan["avg_demand"] == 2000
    assert jan["holiday_days"] == 1
