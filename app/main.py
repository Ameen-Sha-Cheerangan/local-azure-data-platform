"""
Local Azure-style data platform API.

Run:  uvicorn app.main:app --reload
Docs: http://127.0.0.1:8000/docs
"""

import json
import logging
from contextlib import asynccontextmanager
from pathlib import Path

from azure.core.exceptions import ResourceExistsError, ResourceNotFoundError
from azure.storage.blob import ContentSettings
from fastapi import BackgroundTasks, Depends, FastAPI, File, HTTPException, Query, UploadFile
from fastapi.responses import FileResponse, StreamingResponse

from app import jobs as job_store
from app.auth import ensure_bootstrap_admin, require_role
from app.auth import router as auth_router
from app.clients import blob_container, blob_service, bronze_rows, cosmos_database, gold_summary, silver_rows
from app.config import get_settings
from app.pipeline.bronze import parse_csv, safe_filename
from app.pipeline.gold import ml_features_blob_name
from app.pipeline.silver import REQUIRED_COLUMNS, silver_blob_names


@asynccontextmanager
async def lifespan(_: FastAPI):
    try:
        ensure_bootstrap_admin()
    except Exception as e:  # emulator down: API still starts, /health will say why
        logging.getLogger("uvicorn.error").warning("could not create bootstrap admin: %s", e)
    yield


app = FastAPI(
    lifespan=lifespan,
    title="Local Azure-style Data Platform",
    description=(
        "File uploads to Azure Blob Storage, CSV ingestion into Cosmos DB, and a "
        "bronze → silver → gold (medallion) pipeline. Runs against Azurite + the "
        "Cosmos DB emulator by default; point the env vars at real Azure to go live."
    ),
    version="1.1.0",
)
app.include_router(auth_router)


async def read_upload(file: UploadFile) -> bytes:
    """Read an upload, enforcing MAX_UPLOAD_MB and rejecting empty files."""
    limit = get_settings().max_upload_mb * 1024 * 1024
    data = await file.read(limit + 1)
    if len(data) > limit:
        raise HTTPException(413, f"file is larger than {get_settings().max_upload_mb} MB")
    if not data:
        raise HTTPException(400, "file is empty")
    return data


# ---------------------------------------------------------------
# Health
# ---------------------------------------------------------------
@app.get("/", tags=["health"])
def root():
    return {"service": app.title, "docs": "/docs", "health": "/health", "login": "/auth/token"}


@app.get("/health", tags=["health"])
def health():
    s = get_settings()
    checks = {}
    try:
        blob_service().get_account_information()
        checks["blob_storage"] = {"ok": True, "account": blob_service().account_name}
    except Exception as e:
        checks["blob_storage"] = {"ok": False, "error": str(e).splitlines()[0]}
    try:
        cosmos_database().read()
        checks["cosmos_db"] = {"ok": True, "database": s.cosmos_database}
    except Exception as e:
        checks["cosmos_db"] = {"ok": False, "error": str(e).splitlines()[0]}

    healthy = all(c["ok"] for c in checks.values())
    if not healthy:
        raise HTTPException(503, {"status": "unhealthy", "checks": checks})
    return {"status": "healthy", "checks": checks}


# ---------------------------------------------------------------
# Generic file uploads -> Blob Storage
# ---------------------------------------------------------------
@app.post("/files", status_code=201, tags=["files"])
async def upload_file(
    file: UploadFile = File(...),
    overwrite: bool = False,
    user: dict = Depends(require_role("ingestor")),
):
    """Upload any file to the `uploads` blob container. Requires **ingestor**."""
    data = await read_upload(file)
    name = safe_filename(file.filename)
    blob = blob_container(get_settings().uploads_container).get_blob_client(name)
    try:
        blob.upload_blob(
            data,
            overwrite=overwrite,
            metadata={"uploaded_by": user["username"]},
            content_settings=ContentSettings(content_type=file.content_type or "application/octet-stream"),
        )
    except ResourceExistsError:
        raise HTTPException(409, f"{name!r} already exists - pass ?overwrite=true to replace it")
    return {
        "name": name,
        "container": get_settings().uploads_container,
        "size_bytes": len(data),
        "content_type": file.content_type,
        "uploaded_by": user["username"],
        "url": blob.url,
    }


@app.get("/files", tags=["files"], dependencies=[Depends(require_role("analyst"))])
def list_files(prefix: str | None = None):
    container = blob_container(get_settings().uploads_container)
    return [
        {"name": b.name, "size_bytes": b.size, "last_modified": b.last_modified}
        for b in container.list_blobs(name_starts_with=prefix)
    ]


@app.get("/files/{name}", tags=["files"], dependencies=[Depends(require_role("analyst"))])
def download_file(name: str):
    blob = blob_container(get_settings().uploads_container).get_blob_client(name)
    try:
        stream = blob.download_blob()
    except ResourceNotFoundError:
        raise HTTPException(404, f"{name!r} not found")
    return StreamingResponse(
        stream.chunks(),
        media_type=stream.properties.content_settings.content_type or "application/octet-stream",
        headers={"Content-Disposition": f'attachment; filename="{name}"'},
    )


@app.delete("/files/{name}", status_code=204, tags=["files"], dependencies=[Depends(require_role("admin"))])
def delete_file(name: str):
    try:
        blob_container(get_settings().uploads_container).get_blob_client(name).delete_blob()
    except ResourceNotFoundError:
        raise HTTPException(404, f"{name!r} not found")


# ---------------------------------------------------------------
# CSV ingestion -> Blob (bronze) -> Cosmos, then silver + gold
# ---------------------------------------------------------------
@app.post("/upload", status_code=202, tags=["csv ingestion"], summary="Upload a CSV and run the pipeline")
@app.post("/csv/ingest", status_code=202, tags=["csv ingestion"], summary="Upload a CSV (same as /upload)")
async def ingest_csv(
    background: BackgroundTasks,
    file: UploadFile = File(...),
    run_pipeline: bool = Query(True, description="also build silver + gold (needs the demand-forecast columns)"),
    user: dict = Depends(require_role("ingestor")),
):
    """
    Upload a CSV. It is validated immediately (400 if unusable), stored in Blob
    Storage, then pulled back from the blob and processed into bronze, silver
    and gold in the background. Poll `GET /jobs/{job_id}` for progress.
    Requires **ingestor**.
    """
    if not (file.filename or "").lower().endswith(".csv"):
        raise HTTPException(400, "only .csv files are accepted on this endpoint")
    data = await read_upload(file)
    try:
        header, rows = parse_csv(data)
    except ValueError as e:
        raise HTTPException(400, f"invalid CSV: {e}")

    if run_pipeline:
        missing = [c for c in REQUIRED_COLUMNS if c not in header]
        if missing:
            raise HTTPException(
                400,
                f"CSV is missing columns needed for silver/gold: {missing}. "
                "Use ?run_pipeline=false to ingest it into bronze only.",
            )

    upload_id = job_store.new_upload_id()
    stages = ["bronze", "silver", "gold"] if run_pipeline else ["bronze"]
    job = job_store.create_job(upload_id, safe_filename(file.filename), len(data), stages, owner=user["username"])
    background.add_task(job_store.run_job, upload_id, data, file.filename)
    return {
        "job_id": upload_id,
        "upload_id": upload_id,
        "status": job["status"],
        "rows_detected": len(rows),
        "columns": header,
        "stages": stages,
        "status_url": f"/jobs/{upload_id}",
    }


@app.get("/csv/{upload_id}/rows", tags=["csv ingestion"], dependencies=[Depends(require_role("analyst"))])
def bronze_rows_for_upload(upload_id: str, limit: int = Query(20, ge=1, le=1000), offset: int = Query(0, ge=0)):
    """Rows of one uploaded CSV, as stored in the Cosmos bronze container."""
    items = list(bronze_rows().query_items(
        "SELECT c.row_number, c.data, c.malformed FROM c ORDER BY c.row_number OFFSET @o LIMIT @l",
        parameters=[{"name": "@o", "value": offset}, {"name": "@l", "value": limit}],
        partition_key=upload_id,
    ))
    if not items and offset == 0:
        raise HTTPException(404, f"no rows for upload_id {upload_id!r}")
    return {"upload_id": upload_id, "offset": offset, "count": len(items), "rows": items}


@app.get("/csv/{upload_id}/rejected", tags=["csv ingestion"], dependencies=[Depends(require_role("analyst"))])
def rejected_rows(upload_id: str, limit: int = Query(50, ge=1, le=1000)):
    """Rows the silver step rejected, with the reason."""
    _, name = silver_blob_names(upload_id)
    try:
        text = blob_container(get_settings().silver_container).get_blob_client(name).download_blob().readall()
    except ResourceNotFoundError:
        raise HTTPException(404, f"silver has not run for upload_id {upload_id!r}")
    rows = [json.loads(line) for line in text.decode("utf-8").splitlines() if line.strip()]
    return {"upload_id": upload_id, "total": len(rows), "rows": rows[:limit]}


@app.get("/csv/{upload_id}/silver", tags=["csv ingestion"], dependencies=[Depends(require_role("analyst"))])
def silver_rows_for_upload(
    upload_id: str,
    limit: int = Query(20, ge=1, le=1000),
    offset: int = Query(0, ge=0),
    imputed_only: bool = Query(False, description="only rows where a missing value was filled in"),
):
    """Cleaned, typed rows from the Cosmos silver container."""
    where = "WHERE ARRAY_LENGTH(c.imputed_fields) > 0" if imputed_only else ""
    items = list(silver_rows().query_items(
        f"SELECT * FROM c {where} ORDER BY c.row_number OFFSET @o LIMIT @l",
        parameters=[{"name": "@o", "value": offset}, {"name": "@l", "value": limit}],
        partition_key=upload_id,
    ))
    if not items and offset == 0 and not imputed_only:
        raise HTTPException(404, f"no silver rows for upload_id {upload_id!r}")
    rows = [{k: v for k, v in d.items() if not k.startswith("_") and k not in ("id", "upload_id")} for d in items]
    return {"upload_id": upload_id, "offset": offset, "count": len(rows), "rows": rows}

# ---------------------------------------------------------------
# Jobs
# ---------------------------------------------------------------
@app.get("/jobs", tags=["jobs"], dependencies=[Depends(require_role("viewer"))])
def list_jobs(limit: int = Query(20, ge=1, le=100)):
    return job_store.list_jobs(limit)


@app.get("/jobs/{job_id}", tags=["jobs"], dependencies=[Depends(require_role("viewer"))])
def get_job(job_id: str):
    job = job_store.get_job(job_id)
    if job is None:
        raise HTTPException(404, f"job {job_id!r} not found")
    return job


@app.post("/jobs/{job_id}/rerun", status_code=202, tags=["jobs"], dependencies=[Depends(require_role("ingestor"))])
def rerun_job(job_id: str, background: BackgroundTasks):
    """Rebuild silver + gold from the stored bronze file (e.g. after changing cleaning rules)."""
    job = job_store.get_job(job_id)
    if job is None:
        raise HTTPException(404, f"job {job_id!r} not found")
    if job["stages"].get("bronze", {}).get("status") != "succeeded":
        raise HTTPException(409, "bronze stage has not succeeded for this job")
    if job["status"] in ("queued", "running"):
        raise HTTPException(409, f"job is already {job['status']}")
    job = job_store.rerun_pipeline(job_id)
    background.add_task(job_store.run_job, job_id)
    return {"job_id": job_id, "status": job["status"], "status_url": f"/jobs/{job_id}"}


@app.delete("/jobs/{job_id}", tags=["jobs"], dependencies=[Depends(require_role("admin"))])
def delete_job(job_id: str):
    """Delete a job and all data it produced: bronze rows, silver/gold files, gold summaries."""
    job = job_store.get_job(job_id)
    if job is None:
        raise HTTPException(404, f"job {job_id!r} not found")
    if job["status"] in ("queued", "running"):
        raise HTTPException(409, f"job is {job['status']} - wait for it to finish")
    return {"job_id": job_id, "deleted": job_store.delete_job_data(job_id)}


# ---------------------------------------------------------------
# Self-check page
# ---------------------------------------------------------------
@app.get("/check", include_in_schema=False)
def check_page():
    """Browser page that runs every endpoint end to end. Open http://127.0.0.1:8000/check"""
    return FileResponse(Path(__file__).parent / "static" / "check.html", media_type="text/html")


# ---------------------------------------------------------------
# Gold layer (Cosmos)
# ---------------------------------------------------------------
@app.get("/gold/summary", tags=["gold"], dependencies=[Depends(require_role("viewer"))])
def gold(
    upload_id: str | None = None,
    product_id: str | None = None,
    year_month: str | None = Query(None, pattern=r"^\d{4}-\d{2}$"),
    limit: int = Query(100, ge=1, le=1000),
):
    """Monthly demand summary per product, read from Cosmos DB."""
    filters, params = [], [{"name": "@l", "value": limit}]
    for field, value in (("upload_id", upload_id), ("product_id", product_id), ("year_month", year_month)):
        if value:
            filters.append(f"c.{field} = @{field}")
            params.append({"name": f"@{field}", "value": value.upper() if field == "product_id" else value})
    where = f"WHERE {' AND '.join(filters)}" if filters else ""
    query = f"SELECT * FROM c {where} ORDER BY c.year_month OFFSET 0 LIMIT @l"
    items = gold_summary().query_items(query, parameters=params, enable_cross_partition_query=True)
    return [{k: v for k, v in d.items() if not k.startswith("_")} for d in items]


@app.get("/gold/{upload_id}/ml-features", tags=["gold"], dependencies=[Depends(require_role("analyst"))])
def ml_features(upload_id: str):
    """Download the ML-ready feature table (CSV): numeric features, one-hot categories, target `demand`."""
    blob = blob_container(get_settings().gold_container).get_blob_client(ml_features_blob_name(upload_id))
    try:
        stream = blob.download_blob()
    except ResourceNotFoundError:
        raise HTTPException(404, f"gold has not run for upload_id {upload_id!r}")
    return StreamingResponse(
        stream.chunks(),
        media_type="text/csv",
        headers={"Content-Disposition": f'attachment; filename="ml_features_{upload_id}.csv"'},
    )
