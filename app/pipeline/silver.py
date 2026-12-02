"""
SILVER - clean + typed.

  Blob bronze/raw/<upload_id>/*.csv ──▶ Blob silver/<upload_id>/clean.jsonl
                                     └─▶ Blob silver/<upload_id>/rejected.jsonl  (row + reason)

  * strings -> int / float / bool / date, snake_case names
  * rows failing business rules are set aside with a reason, never silently dropped
  * exact duplicates removed
  * derived columns: year_month, final_price, price_gap_vs_competitor
"""

import json
from datetime import date, datetime, timezone

from app.clients import blob_container
from app.config import get_settings
from app.pipeline.bronze import download_raw, parse_csv

REQUIRED_COLUMNS = [
    "Date", "Product_ID", "Base_Sales", "Marketing_Campaign", "Marketing_Effect",
    "Seasonal_Trend", "Seasonal_Effect", "Price", "Discount", "Competitor_Price",
    "Stock_Availability", "Public_Holiday", "Demand",
]
VALID_CAMPAIGNS = {"Email", "None", "Radio", "Social Media", "TV"}
VALID_SEASONS = {"Spring", "Summer", "Fall", "Winter"}


def parse_bool(value: str) -> bool:
    v = value.strip().lower()
    if v in ("true", "1", "yes"):
        return True
    if v in ("false", "0", "no"):
        return False
    raise ValueError(f"not a boolean: {value!r}")


def clean_row(row_number: int, raw: dict) -> dict:
    """Bronze row (all strings) -> silver record. Raises ValueError if invalid."""
    rec = {
        "row_number": row_number,
        "date": date.fromisoformat(raw["Date"].strip()).isoformat(),
        "product_id": raw["Product_ID"].strip().upper(),
        "base_sales": int(float(raw["Base_Sales"])),
        "marketing_campaign": raw["Marketing_Campaign"].strip(),
        "marketing_effect": round(float(raw["Marketing_Effect"]), 4),
        "seasonal_trend": raw["Seasonal_Trend"].strip(),
        "seasonal_effect": round(float(raw["Seasonal_Effect"]), 4),
        "price": round(float(raw["Price"]), 2),
        "discount": round(float(raw["Discount"]), 4),
        "competitor_price": round(float(raw["Competitor_Price"]), 2),
        "stock_availability": int(float(raw["Stock_Availability"])),
        "public_holiday": parse_bool(raw["Public_Holiday"]),
        "demand": int(float(raw["Demand"])),
    }

    if not rec["product_id"]:
        raise ValueError("missing product_id")
    if rec["marketing_campaign"] not in VALID_CAMPAIGNS:
        raise ValueError(f"unknown campaign {rec['marketing_campaign']!r}")
    if rec["seasonal_trend"] not in VALID_SEASONS:
        raise ValueError(f"unknown season {rec['seasonal_trend']!r}")
    if rec["price"] <= 0 or rec["competitor_price"] <= 0:
        raise ValueError("price must be > 0")
    if not 0 <= rec["discount"] < 1:
        raise ValueError("discount must be in [0, 1)")
    if rec["stock_availability"] < 0 or rec["demand"] < 0 or rec["base_sales"] < 0:
        raise ValueError("negative count")

    rec["year_month"] = rec["date"][:7]
    rec["final_price"] = round(rec["price"] * (1 - rec["discount"]), 2)
    rec["price_gap_vs_competitor"] = round(rec["final_price"] - rec["competitor_price"], 2)
    return rec


def build_silver(header: list[str], rows: list[list[str]]) -> tuple[list[dict], list[dict]]:
    missing = [c for c in REQUIRED_COLUMNS if c not in header]
    if missing:
        raise ValueError(f"CSV is missing required columns for the demand pipeline: {missing}")

    clean, rejected, seen = [], [], set()
    for row_number, row in enumerate(rows, start=1):
        raw = dict(zip(header, row))
        if len(row) != len(header):
            rejected.append({"row_number": row_number, "reason": "column count does not match header", "raw": row})
            continue
        try:
            rec = clean_row(row_number, raw)
        except (ValueError, KeyError, TypeError) as e:
            rejected.append({"row_number": row_number, "reason": f"{type(e).__name__}: {e}", "raw": raw})
            continue

        key = tuple(v for k, v in rec.items() if k != "row_number")
        if key in seen:
            rejected.append({"row_number": row_number, "reason": "duplicate row", "raw": raw})
            continue
        seen.add(key)
        clean.append(rec)
    return clean, rejected


def silver_blob_names(upload_id: str) -> tuple[str, str]:
    return f"{upload_id}/clean.jsonl", f"{upload_id}/rejected.jsonl"


def run_silver(upload_id: str) -> dict:
    _, data = download_raw(upload_id)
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

    return {
        "clean_blob": f"{s.silver_container}/{clean_name}",
        "rejected_blob": f"{s.silver_container}/{rejected_name}",
        "clean_rows": len(clean),
        "rejected_rows": len(rejected),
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
