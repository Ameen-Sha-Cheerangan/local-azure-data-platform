"""
SILVER - clean, validate, standardise.

  Blob bronze/raw/<upload_id>/*.csv ──▶ Blob   silver/<upload_id>/clean.jsonl
                                     ├─▶ Blob   silver/<upload_id>/rejected.jsonl  (row + reason)
                                     └─▶ Cosmos silver_rows  (one typed doc per clean row)

  * missing values: rows missing a KEY field are rejected; other fields are
    filled with a documented default and listed in `imputed_fields`
  * standardise: trimmed text, canonical category spelling ("tv" -> "TV"),
    several date formats -> ISO dates, snake_case column names
  * fix types: strings -> int / float / bool / date
  * validate business rules; failures are set aside with a reason, never silently dropped
  * remove exact duplicates
  * derived columns: year_month, final_price, price_gap_vs_competitor
"""

import json
import statistics
from collections import Counter
from datetime import date, datetime, timezone

from app.clients import blob_container, silver_rows
from app.config import get_settings
from app.pipeline.bronze import download_raw, parse_csv, write_documents

REQUIRED_COLUMNS = [
    "Date", "Product_ID", "Base_Sales", "Marketing_Campaign", "Marketing_Effect",
    "Seasonal_Trend", "Seasonal_Effect", "Price", "Discount", "Competitor_Price",
    "Stock_Availability", "Public_Holiday", "Demand",
]

# A row without one of these can't be trusted at all -> rejected.
KEY_FIELDS = ["Date", "Product_ID", "Price", "Demand"]

# How every other missing value is filled (see impute_defaults below).
IMPUTATION_RULES = {
    "Marketing_Campaign": "'None' (no campaign ran)",
    "Marketing_Effect": "1.0 (no effect)",
    "Seasonal_Trend": "derived from the month",
    "Seasonal_Effect": "1.0 (no effect)",
    "Discount": "0.0 (no discount)",
    "Competitor_Price": "the row's own price (no gap)",
    "Base_Sales": "median of the file",
    "Stock_Availability": "median of the file",
    "Public_Holiday": "False",
}

MISSING_TOKENS = {"", "na", "n/a", "nan", "null"}  # note: "None" is a real campaign value

CAMPAIGNS = {
    "email": "Email", "e-mail": "Email",
    "none": "None", "no campaign": "None",
    "radio": "Radio",
    "social media": "Social Media", "social_media": "Social Media", "socialmedia": "Social Media", "social": "Social Media",
    "tv": "TV", "television": "TV",
}
SEASONS = {"spring": "Spring", "summer": "Summer", "fall": "Fall", "autumn": "Fall", "winter": "Winter"}
MONTH_TO_SEASON = {12: "Winter", 1: "Winter", 2: "Winter", 3: "Spring", 4: "Spring", 5: "Spring",
                   6: "Summer", 7: "Summer", 8: "Summer", 9: "Fall", 10: "Fall", 11: "Fall"}
DATE_FORMATS = ["%Y-%m-%d", "%Y/%m/%d", "%d-%m-%Y", "%d/%m/%Y"]


# ---------------------------------------------------------------
# helpers
# ---------------------------------------------------------------
def is_missing(value) -> bool:
    return value is None or value.strip().lower() in MISSING_TOKENS


def parse_bool(value: str) -> bool:
    v = value.strip().lower()
    if v in ("true", "1", "yes", "y"):
        return True
    if v in ("false", "0", "no", "n"):
        return False
    raise ValueError(f"not a boolean: {value!r}")


def parse_date(value: str) -> date:
    text = value.strip()
    for fmt in DATE_FORMATS:
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            continue
    raise ValueError(f"unrecognised date {value!r} (use YYYY-MM-DD)")


def canonical(value: str, mapping: dict, what: str) -> str:
    key = " ".join(value.strip().lower().split())
    if key not in mapping:
        raise ValueError(f"unknown {what} {value.strip()!r}")
    return mapping[key]


def file_medians(header: list[str], rows: list[list[str]]) -> dict:
    """Medians used to fill missing counts, computed from the values that are present."""
    medians = {}
    for col in ("Base_Sales", "Stock_Availability"):
        i = header.index(col)
        values = []
        for row in rows:
            if i < len(row) and not is_missing(row[i]):
                try:
                    values.append(float(row[i]))
                except ValueError:
                    pass
        medians[col] = int(statistics.median(values)) if values else 0
    return medians


# ---------------------------------------------------------------
# one row
# ---------------------------------------------------------------
def clean_row(row_number: int, raw: dict, medians: dict | None = None) -> dict:
    """Bronze row (all strings) -> silver record. Raises ValueError if the row can't be used."""
    medians = medians or {"Base_Sales": 0, "Stock_Availability": 0}

    for field in KEY_FIELDS:
        if is_missing(raw.get(field)):
            raise ValueError(f"missing value in required field {field!r}")

    imputed = []

    def get(field, default):
        if is_missing(raw.get(field)):
            imputed.append(field)
            return default
        return raw[field]

    d = parse_date(raw["Date"])
    price = round(float(raw["Price"]), 2)
    rec = {
        "row_number": row_number,
        "date": d.isoformat(),
        "product_id": raw["Product_ID"].strip().upper(),
        "base_sales": int(float(get("Base_Sales", medians["Base_Sales"]))),
        "marketing_campaign": canonical(get("Marketing_Campaign", "None"), CAMPAIGNS, "campaign"),
        "marketing_effect": round(float(get("Marketing_Effect", 1.0)), 4),
        "seasonal_trend": canonical(get("Seasonal_Trend", MONTH_TO_SEASON[d.month]), SEASONS, "season"),
        "seasonal_effect": round(float(get("Seasonal_Effect", 1.0)), 4),
        "price": price,
        "discount": round(float(get("Discount", 0.0)), 4),
        "competitor_price": round(float(get("Competitor_Price", price)), 2),
        "stock_availability": int(float(get("Stock_Availability", medians["Stock_Availability"]))),
        "public_holiday": parse_bool(str(get("Public_Holiday", "False"))),
        "demand": int(float(raw["Demand"])),
    }

    if rec["price"] <= 0 or rec["competitor_price"] <= 0:
        raise ValueError("price must be > 0")
    if not 0 <= rec["discount"] < 1:
        raise ValueError("discount must be in [0, 1)")
    if rec["stock_availability"] < 0 or rec["demand"] < 0 or rec["base_sales"] < 0:
        raise ValueError("negative count")

    rec["year_month"] = rec["date"][:7]
    rec["final_price"] = round(rec["price"] * (1 - rec["discount"]), 2)
    rec["price_gap_vs_competitor"] = round(rec["final_price"] - rec["competitor_price"], 2)
    rec["imputed_fields"] = imputed
    return rec


# ---------------------------------------------------------------
# whole file
# ---------------------------------------------------------------
def build_silver(header: list[str], rows: list[list[str]]) -> tuple[list[dict], list[dict]]:
    missing = [c for c in REQUIRED_COLUMNS if c not in header]
    if missing:
        raise ValueError(f"CSV is missing required columns for the demand pipeline: {missing}")

    medians = file_medians(header, rows)
    clean, rejected, seen = [], [], set()
    for row_number, row in enumerate(rows, start=1):
        raw = dict(zip(header, row))
        if len(row) != len(header):
            rejected.append({"row_number": row_number, "reason": "column count does not match header", "raw": row})
            continue
        try:
            rec = clean_row(row_number, raw, medians)
        except (ValueError, KeyError, TypeError) as e:
            rejected.append({"row_number": row_number, "reason": f"{type(e).__name__}: {e}", "raw": raw})
            continue

        key = json.dumps({k: v for k, v in rec.items() if k not in ("row_number", "imputed_fields")}, sort_keys=True)
        if key in seen:
            rejected.append({"row_number": row_number, "reason": "duplicate row", "raw": raw})
            continue
        seen.add(key)
        clean.append(rec)
    return clean, rejected


def silver_blob_names(upload_id: str) -> tuple[str, str]:
    return f"{upload_id}/clean.jsonl", f"{upload_id}/rejected.jsonl"


def run_silver(upload_id: str) -> dict:
    _, data = download_raw(upload_id)  # pulled back from Blob, not from the request
    header, rows = parse_csv(data)
    clean, rejected = build_silver(header, rows)

    s = get_settings()
    container = blob_container(s.silver_container)
    processed_at = datetime.now(timezone.utc).isoformat()
    clean_name, rejected_name = silver_blob_names(upload_id)
    for name, records in ((clean_name, clean), (rejected_name, rejected)):
        container.get_blob_client(name).upload_blob(
            "\n".join(json.dumps(r) for r in records).encode("utf-8"),
            overwrite=True,
            metadata={"processed_at": processed_at, "row_count": str(len(records))},
        )

    docs = [{**rec, "id": f"{upload_id}-{rec['row_number']}", "upload_id": upload_id} for rec in clean]
    written = write_documents(upload_id, docs, silver_rows()) if docs else 0

    imputed = Counter(f for rec in clean for f in rec["imputed_fields"])
    return {
        "clean_blob": f"{s.silver_container}/{clean_name}",
        "rejected_blob": f"{s.silver_container}/{rejected_name}",
        "cosmos_container": f"{s.cosmos_database}/{s.cosmos_silver_container}",
        "cosmos_docs_written": written,
        "clean_rows": len(clean),
        "rejected_rows": len(rejected),
        "rows_with_imputed_values": sum(1 for rec in clean if rec["imputed_fields"]),
        "imputed_values": dict(imputed),
        "rejected_sample": rejected[:5],
    }


def read_silver(upload_id: str) -> list[dict]:
    clean_name, _ = silver_blob_names(upload_id)
    text = (
        blob_container(get_settings().silver_container)
        .get_blob_client(clean_name)
        .download_blob()
        .readall()
        .decode("utf-8")
    )
    return [json.loads(line) for line in text.splitlines() if line.strip()]
