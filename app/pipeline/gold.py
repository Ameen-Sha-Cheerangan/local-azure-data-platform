"""
GOLD - business-ready aggregates.

  Blob silver/<upload_id>/clean.jsonl ──▶ Cosmos gold_demand_summary   (one doc per product per month)
                                     └─▶ Blob gold/<upload_id>/demand_monthly_summary.csv
"""

import csv
import io
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

from app.clients import blob_container, gold_summary
from app.config import get_settings
from app.pipeline.silver import read_silver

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


def run_gold(upload_id: str) -> dict:
    s = get_settings()
    summary = build_gold(upload_id, read_silver(upload_id))
    if not summary:
        raise ValueError("silver layer has no clean rows to aggregate")

    container = gold_summary()
    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(container.upsert_item, summary))

    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=CSV_COLUMNS, extrasaction="ignore", lineterminator="\n")
    writer.writeheader()
    writer.writerows(summary)
    blob_name = f"{upload_id}/demand_monthly_summary.csv"
    blob_container(s.gold_container).get_blob_client(blob_name).upload_blob(
        buf.getvalue().encode("utf-8"), overwrite=True
    )

    return {
        "cosmos_container": f"{s.cosmos_database}/{s.cosmos_gold_container}",
        "cosmos_docs_written": len(summary),
        "csv_blob": f"{s.gold_container}/{blob_name}",
        "products": sorted({d["product_id"] for d in summary}),
    }
