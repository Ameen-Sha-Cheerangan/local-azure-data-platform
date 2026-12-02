"""Unit tests for CSV parsing and silver cleaning rules (no emulators needed)."""

import pytest

from app.pipeline.bronze import parse_csv, safe_filename
from pathlib import Path

from app.pipeline.gold import build_gold, build_ml_features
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
    ("Date", "2023-13-40", "unrecognised date"),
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


# ---------------------------------------------------------------
# missing values + standardisation
# ---------------------------------------------------------------
@pytest.mark.parametrize("field", ["Date", "Product_ID", "Price", "Demand"])
@pytest.mark.parametrize("blank", ["", "  ", "NA", "null", "NaN"])
def test_missing_key_field_rejects_row(field, blank):
    with pytest.raises(ValueError, match=f"missing value in required field '{field}'"):
        clean_row(1, {**GOOD, field: blank})


def test_missing_optional_fields_are_imputed():
    rec = clean_row(1, {
        **GOOD, "Date": "2023-07-10", "Marketing_Campaign": "", "Marketing_Effect": "",
        "Seasonal_Trend": "", "Seasonal_Effect": "NA", "Discount": "", "Competitor_Price": "",
        "Base_Sales": "", "Stock_Availability": "", "Public_Holiday": "",
    }, medians={"Base_Sales": 70, "Stock_Availability": 150})
    assert rec["marketing_campaign"] == "None"
    assert rec["marketing_effect"] == 1.0
    assert rec["seasonal_trend"] == "Summer"          # July
    assert rec["seasonal_effect"] == 1.0
    assert rec["discount"] == 0.0
    assert rec["competitor_price"] == rec["price"] == 50.0
    assert rec["base_sales"] == 70 and rec["stock_availability"] == 150
    assert rec["public_holiday"] is False
    assert sorted(rec["imputed_fields"]) == sorted([
        "Marketing_Campaign", "Marketing_Effect", "Seasonal_Trend", "Seasonal_Effect", "Discount",
        "Competitor_Price", "Base_Sales", "Stock_Availability", "Public_Holiday",
    ])


def test_complete_row_has_no_imputed_fields():
    assert clean_row(1, GOOD)["imputed_fields"] == []


def test_none_campaign_is_a_value_not_missing():
    rec = clean_row(1, {**GOOD, "Marketing_Campaign": "None"})
    assert rec["marketing_campaign"] == "None" and rec["imputed_fields"] == []


@pytest.mark.parametrize("field, raw, out_field, expected", [
    ("Marketing_Campaign", "tv", "marketing_campaign", "TV"),
    ("Marketing_Campaign", "  social   MEDIA ", "marketing_campaign", "Social Media"),
    ("Marketing_Campaign", "e-mail", "marketing_campaign", "Email"),
    ("Seasonal_Trend", "autumn", "seasonal_trend", "Fall"),
    ("Seasonal_Trend", "WINTER", "seasonal_trend", "Winter"),
    ("Date", "2023/01/15", "date", "2023-01-15"),
    ("Date", "15-01-2023", "date", "2023-01-15"),
    ("Date", "15/01/2023", "date", "2023-01-15"),
    ("Public_Holiday", "yes", "public_holiday", True),
    ("Product_ID", "  p007 ", "product_id", "P007"),
])
def test_values_are_standardised(field, raw, out_field, expected):
    assert clean_row(1, {**GOOD, field: raw})[out_field] == expected


def test_sample_file_with_missing_values():
    data = (Path(__file__).resolve().parent.parent / "sample_data" / "demand_with_missing.csv").read_bytes()
    header, rows = parse_csv(data)
    clean, rejected = build_silver(header, rows)
    assert len(clean) == 4
    assert [r["reason"] for r in rejected] == [
        "ValueError: missing value in required field 'Price'",
        "ValueError: missing value in required field 'Demand'",
    ]
    by_row = {r["row_number"]: r for r in clean}
    assert by_row[2]["marketing_campaign"] == "None" and by_row[2]["discount"] == 0.0
    assert by_row[3]["date"] == "2023-01-04" and by_row[3]["marketing_campaign"] == "TV"
    assert by_row[4]["seasonal_trend"] == "Summer"
    assert by_row[4]["base_sales"] == 70 and by_row[4]["stock_availability"] == 150  # file medians


# ---------------------------------------------------------------
# ML-ready gold
# ---------------------------------------------------------------
def test_ml_features_are_numeric_and_one_hot():
    rows = as_rows(
        {**GOOD, "Date": "2023-01-07", "Public_Holiday": "True"},             # Saturday
        {**GOOD, "Date": "2023-01-02", "Product_ID": "P002", "Marketing_Campaign": "Radio"},
    )
    clean, _ = build_silver(REQUIRED_COLUMNS, rows)
    columns, feats = build_ml_features(clean)

    assert columns[-1] == "demand"
    assert [f["date"] for f in feats] == ["2023-01-02", "2023-01-07"]   # sorted by date
    sat = feats[1]
    assert sat["day_of_week"] == 5 and sat["is_weekend"] == 1 and sat["is_holiday"] == 1
    assert sat["campaign_TV"] == 1 and sat["campaign_Radio"] == 0
    assert sat["product_P001"] == 1 and sat["product_P002"] == 0
    assert sat["price_ratio_vs_competitor"] == 1.0                     # 45 / 45
    for f in feats:
        for col in columns[2:]:
            assert isinstance(f[col], (int, float)), col
