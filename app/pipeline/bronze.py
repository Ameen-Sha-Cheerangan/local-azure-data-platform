"""
BRONZE - raw ingest.

  uploaded CSV ──▶ Blob  bronze/raw/<upload_id>/<file>.csv   (exact bytes)
               └─▶ Cosmos bronze_rows  (one doc per row, values kept as strings)

Bronze never "fixes" data. Rows whose column count doesn't match the
header are still stored, flagged malformed, and rejected later by silver.
"""

import csv
import io
import re
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

from app.clients import blob_container, bronze_rows
from app.config import get_settings

BATCH_SIZE = 100  # Cosmos transactional batch limit
WORKERS = 8


def safe_filename(filename: str) -> str:
    name = re.split(r"[\\/]", filename or "")[-1]
    name = re.sub(r"[^A-Za-z0-9._-]", "_", name).strip("._")
    return name or "upload.csv"


def parse_csv(data: bytes) -> tuple[list[str], list[list[str]]]:
    """Decode and split a CSV. Raises ValueError if it is not a usable CSV."""
    try:
        text = data.decode("utf-8-sig")
    except UnicodeDecodeError as e:
        raise ValueError("file is not UTF-8 text") from e

    try:
        reader = csv.reader(io.StringIO(text))
        header = next(reader, None)
        rows = [row for row in reader if any(cell.strip() for cell in row)]
    except csv.Error as e:
        raise ValueError(f"invalid CSV: {e}") from e

    if not header or not any(h.strip() for h in header):
        raise ValueError("CSV has no header row")
    header = [h.strip() for h in header]
    if "" in header:
        raise ValueError("CSV header has an empty column name")
    if len(set(header)) != len(header):
        raise ValueError("CSV header has duplicate column names")
    if not rows:
        raise ValueError("CSV has a header but no data rows")
    return header, rows


def upload_raw(upload_id: str, filename: str, data: bytes) -> str:
    """Store the original bytes untouched. Returns the blob name."""
    blob_name = f"raw/{upload_id}/{safe_filename(filename)}"
    blob_container(get_settings().bronze_container).get_blob_client(blob_name).upload_blob(
        data, overwrite=True, metadata={"upload_id": upload_id, "original_name": safe_filename(filename)}
    )
    return blob_name


def download_raw(upload_id: str) -> tuple[str, bytes]:
    container = blob_container(get_settings().bronze_container)
    blobs = list(container.list_blobs(name_starts_with=f"raw/{upload_id}/"))
    if not blobs:
        raise FileNotFoundError(f"no bronze file for upload_id {upload_id!r}")
    name = blobs[0].name
    return name, container.get_blob_client(name).download_blob().readall()


def to_documents(upload_id: str, blob_name: str, header: list[str], rows: list[list[str]]) -> list[dict]:
    ingested_at = datetime.now(timezone.utc).isoformat()
    docs = []
    for row_number, row in enumerate(rows, start=1):
        doc = {
            "id": f"{upload_id}-{row_number}",
            "upload_id": upload_id,
            "row_number": row_number,
            "source_blob": blob_name,
            "ingested_at": ingested_at,
            # CSV values live under "data" so a column can never clash with "id" etc.
            "data": dict(zip(header, row)),
        }
        if len(row) != len(header):
            doc["malformed"] = True
            doc["raw_values"] = row
        docs.append(doc)
    return docs


def write_documents(upload_id: str, docs: list[dict], container=None) -> int:
    """Upsert docs to Cosmos in transactional batches of 100 (all docs share one partition)."""
    container = container or bronze_rows()
    chunks = [docs[i : i + BATCH_SIZE] for i in range(0, len(docs), BATCH_SIZE)]

    def write_chunk(chunk):
        container.execute_item_batch(
            batch_operations=[("upsert", (doc,)) for doc in chunk], partition_key=upload_id
        )
        return len(chunk)

    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        return sum(pool.map(write_chunk, chunks))


def run_bronze(upload_id: str, filename: str, data: bytes) -> dict:
    # 1. land the upload in Blob Storage exactly as received
    blob_name = upload_raw(upload_id, filename, data)
    # 2. pull it back from the blob container and process what was stored
    _, stored = download_raw(upload_id)
    header, rows = parse_csv(stored)
    docs = to_documents(upload_id, blob_name, header, rows)
    written = write_documents(upload_id, docs)
    return {
        "blob": f"{get_settings().bronze_container}/{blob_name}",
        "columns": header,
        "rows": len(rows),
        "malformed_rows": sum(1 for d in docs if d.get("malformed")),
        "cosmos_docs_written": written,
    }
