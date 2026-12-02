"""
GOLD - business-ready and ML-ready datasets.

  Blob silver/<upload_id>/clean.jsonl
     ├─▶ BUSINESS: monthly demand summary per product
     │      Cosmos gold_demand_summary (one doc per product per month)
     │      Blob   gold/<upload_id>/demand_monthly_summary.csv
     └─▶ ML: one row per sale, numeric features + target `demand`, sorted by date
            Blob   gold/<upload_id>/ml_features.csv
"""

import csv
import io
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone

from app.clients import blob_container, gold_summary
from app.config import get_settings
from app.pipeline.silver import CAMPAIGNS, SEASONS, read_silver

CAMPAIGN_VALUES = sorted(set(CAMPAIGNS.values()))
SEASON_VALUES = sorted(set(SEASONS.values()))

CSV_COLUMNS = [
    "upload_id", "product_id", "year_month", "row_count", "total_demand", "avg_demand",
    "min_demand", "max_demand", "avg_price", "avg_final_price", "avg_discount",
    "avg_competitor_price", "avg_stock_availability", "holiday_days", "top_campaign",
]


def build_gold(upload_id: str, rows: list[dict]) -> list[dict]:
    groups = defaultdict(list)
    for r in rows:
        groups[(r["product_id"], r["year_month"])].append(r)

    built_at = datetime.now(timezone.utc).isoformat()
    summary = []
    for (product_id, year_month), g in sorted(groups.items()):
        n = len(g)
        demand = [r["demand"] for r in g]
        campaigns = Counter(r["marketing_campaign"] for r in g)

        def avg(field, digits=2):
            return round(sum(r[field] for r in g) / n, digits)

        summary.append({
            "id": f"{upload_id}_{product_id}_{year_month}",
            "upload_id": upload_id,
            "product_id": product_id,
            "year_month": year_month,
            "row_count": n,
            "total_demand": sum(demand),
            "avg_demand": round(sum(demand) / n, 2),
            "min_demand": min(demand),
            "max_demand": max(demand),
            "avg_price": avg("price"),
            "avg_final_price": avg("final_price"),
            "avg_discount": avg("discount", 4),
            "avg_competitor_price": avg("competitor_price"),
            "avg_stock_availability": avg("stock_availability", 1),
            "holiday_days": sum(1 for r in g if r["public_holiday"]),
            "top_campaign": campaigns.most_common(1)[0][0],
            "campaign_counts": dict(campaigns),
            "built_at": built_at,
        })
    return summary


def build_ml_features(rows: list[dict]) -> tuple[list[str], list[dict]]:
    """
    ML-ready table: every column numeric except the two identifiers, categories
    one-hot encoded, calendar features extracted, target `demand` last.
    Sorted by date so a time-based train/test split is a simple slice.
    """
    products = sorted({r["product_id"] for r in rows})
    columns = (
        ["date", "product_id", "year", "month", "quarter", "day_of_week", "is_weekend", "is_holiday",
         "base_sales", "marketing_effect", "seasonal_effect", "price", "discount", "final_price",
         "competitor_price", "price_ratio_vs_competitor", "stock_availability", "had_missing_values"]
        + [f"campaign_{c.replace(' ', '_')}" for c in CAMPAIGN_VALUES]
        + [f"season_{s}" for s in SEASON_VALUES]
        + [f"product_{p}" for p in products]
        + ["demand"]
    )
    out = []
    for r in sorted(rows, key=lambda r: (r["date"], r["product_id"], r["row_number"])):
        d = date.fromisoformat(r["date"])
        feat = {
            "date": r["date"], "product_id": r["product_id"],
            "year": d.year, "month": d.month, "quarter": (d.month - 1) // 3 + 1,
            "day_of_week": d.weekday(), "is_weekend": int(d.weekday() >= 5),
            "is_holiday": int(r["public_holiday"]),
            "base_sales": r["base_sales"], "marketing_effect": r["marketing_effect"],
            "seasonal_effect": r["seasonal_effect"], "price": r["price"], "discount": r["discount"],
            "final_price": r["final_price"], "competitor_price": r["competitor_price"],
            "price_ratio_vs_competitor": round(r["final_price"] / r["competitor_price"], 4),
            "stock_availability": r["stock_availability"],
            "had_missing_values": int(bool(r.get("imputed_fields"))),
            "demand": r["demand"],
        }
        for c in CAMPAIGN_VALUES:
            feat[f"campaign_{c.replace(' ', '_')}"] = int(r["marketing_campaign"] == c)
        for s in SEASON_VALUES:
            feat[f"season_{s}"] = int(r["seasonal_trend"] == s)
        for p in products:
            feat[f"product_{p}"] = int(r["product_id"] == p)
        out.append(feat)
    return columns, out


def to_csv(columns: list[str], rows: list[dict]) -> bytes:
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=columns, extrasaction="ignore", lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return buf.getvalue().encode("utf-8")


def ml_features_blob_name(upload_id: str) -> str:
    return f"{upload_id}/ml_features.csv"


def run_gold(upload_id: str) -> dict:
    s = get_settings()
    silver = read_silver(upload_id)
    summary = build_gold(upload_id, silver)
    if not summary:
        raise ValueError("silver layer has no clean rows to aggregate")

    container = gold_summary()
    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(container.upsert_item, summary))

    gold_blobs = blob_container(s.gold_container)
    blob_name = f"{upload_id}/demand_monthly_summary.csv"
    gold_blobs.get_blob_client(blob_name).upload_blob(to_csv(CSV_COLUMNS, summary), overwrite=True)

    ml_columns, ml_rows = build_ml_features(silver)
    gold_blobs.get_blob_client(ml_features_blob_name(upload_id)).upload_blob(
        to_csv(ml_columns, ml_rows), overwrite=True
    )

    return {
        "cosmos_container": f"{s.cosmos_database}/{s.cosmos_gold_container}",
        "cosmos_docs_written": len(summary),
        "csv_blob": f"{s.gold_container}/{blob_name}",
        "products": sorted({d["product_id"] for d in summary}),
        "ml_features_blob": f"{s.gold_container}/{ml_features_blob_name(upload_id)}",
        "ml_feature_rows": len(ml_rows),
        "ml_feature_columns": len(ml_columns),
    }
