"""
Ingestion jobs, stored in Cosmos so their status survives an API restart.

A job runs: bronze -> (silver -> gold, if run_pipeline). Each stage's
result is saved on the job document as it finishes.
"""

import traceback
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

from app.clients import blob_container, bronze_rows, gold_summary, jobs, silver_rows
from app.config import get_settings
from app.pipeline.bronze import run_bronze
from app.pipeline.gold import run_gold
from app.pipeline.silver import run_silver


def now() -> str:
    return datetime.now(timezone.utc).isoformat()


def new_upload_id() -> str:
    return f"{datetime.now(timezone.utc):%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:8]}"


def create_job(upload_id: str, filename: str, size_bytes: int, stages: list[str], owner: str = "cli") -> dict:
    job = {
        "id": upload_id,
        "upload_id": upload_id,
        "owner": owner,
        "filename": filename,
        "size_bytes": size_bytes,
        "status": "queued",
        "stages": {name: {"status": "pending"} for name in stages},
        "error": None,
        "created_at": now(),
        "updated_at": now(),
    }
    jobs().create_item(job)
    return job


def get_job(job_id: str) -> dict | None:
    items = list(jobs().query_items(
        "SELECT * FROM c WHERE c.id = @id", parameters=[{"name": "@id", "value": job_id}],
        partition_key=job_id,
    ))
    return clean_job(items[0]) if items else None


def list_jobs(limit: int = 20) -> list[dict]:
    items = jobs().query_items(
        "SELECT TOP @n * FROM c ORDER BY c.created_at DESC",
        parameters=[{"name": "@n", "value": limit}],
        enable_cross_partition_query=True,
    )
    return [clean_job(j) for j in items]


def clean_job(job: dict) -> dict:
    return {k: v for k, v in job.items() if not k.startswith("_")}


def _save(job: dict) -> None:
    job["updated_at"] = now()
    jobs().upsert_item(job)


def run_job(job_id: str, data: bytes | None = None, filename: str | None = None) -> dict:
    """Run every pending stage of a job. Called from a FastAPI background task."""
    job = get_job(job_id)
    stage_funcs = {
        "bronze": lambda: run_bronze(job_id, filename, data),
        "silver": lambda: run_silver(job_id),
        "gold": lambda: run_gold(job_id),
    }

    job["status"] = "running"
    _save(job)
    for name, stage in job["stages"].items():
        if stage["status"] == "succeeded":
            continue
        stage.update(status="running", started_at=now())
        _save(job)
        try:
            stage["result"] = stage_funcs[name]()
            stage.update(status="succeeded", finished_at=now())
        except Exception as e:  # record the failure on the job instead of losing it
            stage.update(status="failed", finished_at=now(), error=f"{type(e).__name__}: {e}")
            job.update(status="failed", error=f"stage {name!r} failed: {e}")
            job["traceback"] = traceback.format_exc(limit=5)
            _save(job)
            return job
        _save(job)

    job["status"] = "succeeded"
    _save(job)
    return job


def rerun_pipeline(job_id: str) -> dict:
    """Mark silver + gold pending again so they are recomputed from the stored bronze file."""
    job = get_job(job_id)
    for name in ("silver", "gold"):
        job["stages"][name] = {"status": "pending"}
    job.update(status="queued", error=None)
    job.pop("traceback", None)
    _save(job)
    return job


def delete_job_data(job_id: str) -> dict:
    """Remove a job and everything it produced in every layer, in both stores."""
    s = get_settings()
    deleted = {"bronze_rows": 0, "silver_rows": 0, "gold_docs": 0, "blobs": 0}

    for key, container in (("bronze_rows", bronze_rows()), ("silver_rows", silver_rows())):
        ids = [d["id"] for d in container.query_items("SELECT c.id FROM c", partition_key=job_id)]
        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(lambda i, c=container: c.delete_item(i, partition_key=job_id), ids))
        deleted[key] = len(ids)

    gold = gold_summary()
    docs = list(gold.query_items(
        "SELECT c.id, c.product_id FROM c WHERE c.upload_id = @u",
        parameters=[{"name": "@u", "value": job_id}], enable_cross_partition_query=True,
    ))
    for d in docs:
        gold.delete_item(d["id"], partition_key=d["product_id"])
    deleted["gold_docs"] = len(docs)

    for container_name, prefix in (
        (s.bronze_container, f"raw/{job_id}/"),
        (s.silver_container, f"{job_id}/"),
        (s.gold_container, f"{job_id}/"),
    ):
        container = blob_container(container_name)
        for blob in container.list_blobs(name_starts_with=prefix):
            container.delete_blob(blob.name)
            deleted["blobs"] += 1

    jobs().delete_item(job_id, partition_key=job_id)
    return deleted
