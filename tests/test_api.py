"""
Endpoint tests against the emulators.

FastAPI's TestClient runs background tasks before returning the response,
so after POST /csv/ingest the job has already finished.
"""

import csv
import io

from tests.conftest import SAMPLE_DIR


def upload(client, name, data, path="/csv/ingest", **params):
    return client.post(path, files={"file": (name, data, "text/csv")}, params=params)


# ---------------------------------------------------------------
# health
# ---------------------------------------------------------------
def test_root(client):
    assert client.get("/").json()["docs"] == "/docs"


def test_health(client):
    body = client.get("/health").json()
    assert body["status"] == "healthy"
    assert body["checks"]["blob_storage"]["ok"]
    assert body["checks"]["cosmos_db"]["ok"]


# ---------------------------------------------------------------
# /files - generic blob uploads
# ---------------------------------------------------------------
def test_file_upload_list_download_delete(client):
    r = client.post("/files", files={"file": ("hello.txt", b"hello blob", "text/plain")})
    assert r.status_code == 201
    assert r.json()["name"] == "hello.txt"
    assert r.json()["size_bytes"] == 10

    assert "hello.txt" in [f["name"] for f in client.get("/files").json()]

    r = client.get("/files/hello.txt")
    assert r.status_code == 200
    assert r.content == b"hello blob"
    assert r.headers["content-type"].startswith("text/plain")

    assert client.delete("/files/hello.txt").status_code == 204
    assert client.get("/files/hello.txt").status_code == 404


def test_file_upload_conflict_and_overwrite(client):
    files = {"file": ("dup.txt", b"v1", "text/plain")}
    assert client.post("/files", files=files).status_code == 201
    assert client.post("/files", files=files).status_code == 409
    r = client.post("/files", files={"file": ("dup.txt", b"v2", "text/plain")}, params={"overwrite": True})
    assert r.status_code == 201
    assert client.get("/files/dup.txt").content == b"v2"
    client.delete("/files/dup.txt")


def test_file_upload_sanitises_name(client):
    r = client.post("/files", files={"file": ("../../evil name.txt", b"x", "text/plain")})
    assert r.status_code == 201
    assert r.json()["name"] == "evil_name.txt"
    client.delete("/files/evil_name.txt")


def test_file_upload_rejects_empty_and_too_large(client):
    assert client.post("/files", files={"file": ("e.txt", b"", "text/plain")}).status_code == 400
    big = b"x" * (5 * 1024 * 1024 + 1)  # MAX_UPLOAD_MB=5 in tests
    assert client.post("/files", files={"file": ("big.bin", big, "application/octet-stream")}).status_code == 413


def test_delete_missing_file(client):
    assert client.delete("/files/nope.txt").status_code == 404


# ---------------------------------------------------------------
# /csv/ingest - full medallion pipeline
# ---------------------------------------------------------------
def test_csv_ingest_full_pipeline(client, sample_csv):
    r = upload(client, "demand_sample.csv", sample_csv)
    assert r.status_code == 202
    body = r.json()
    assert body["rows_detected"] == 500
    assert body["stages"] == ["bronze", "silver", "gold"]
    job_id = body["job_id"]

    job = client.get(f"/jobs/{job_id}").json()
    assert job["status"] == "succeeded", job.get("error")
    stages = job["stages"]
    assert stages["bronze"]["result"]["cosmos_docs_written"] == 500
    assert stages["silver"]["result"]["clean_rows"] == 500
    assert stages["silver"]["result"]["rejected_rows"] == 0
    assert stages["silver"]["result"]["cosmos_docs_written"] == 500
    assert stages["gold"]["result"]["cosmos_docs_written"] > 0
    assert stages["gold"]["result"]["ml_feature_rows"] == 500

    # silver rows in Cosmos are typed
    silver = client.get(f"/csv/{job_id}/silver", params={"limit": 1}).json()["rows"][0]
    assert silver["demand"] == 60570 and isinstance(silver["public_holiday"], bool)

    # bronze rows in Cosmos keep the raw strings
    rows = client.get(f"/csv/{job_id}/rows", params={"limit": 5}).json()
    assert rows["count"] == 5
    assert rows["rows"][0]["row_number"] == 1
    assert rows["rows"][0]["data"]["Demand"] == "60570"
    page2 = client.get(f"/csv/{job_id}/rows", params={"limit": 5, "offset": 5}).json()
    assert page2["rows"][0]["row_number"] == 6

    # gold totals in Cosmos match the source CSV
    gold = client.get("/gold/summary", params={"upload_id": job_id}).json()
    expected = sum(int(r["Demand"]) for r in csv.DictReader(io.StringIO(sample_csv.decode())))
    assert sum(d["total_demand"] for d in gold) == expected
    assert sum(d["row_count"] for d in gold) == 500

    # filters
    p1 = client.get("/gold/summary", params={"upload_id": job_id, "product_id": "p001"}).json()
    assert p1 and all(d["product_id"] == "P001" for d in p1)
    assert client.get("/gold/summary", params={"year_month": "2023/01"}).status_code == 422


def test_csv_ingest_rejects_bad_rows(client, errors_csv):
    job_id = upload(client, "demand_with_errors.csv", errors_csv).json()["job_id"]
    job = client.get(f"/jobs/{job_id}").json()
    assert job["status"] == "succeeded"
    assert job["stages"]["bronze"]["result"]["malformed_rows"] == 1
    assert job["stages"]["silver"]["result"]["clean_rows"] == 5

    rejected = client.get(f"/csv/{job_id}/rejected").json()
    reasons = " | ".join(r["reason"] for r in rejected["rows"])
    assert rejected["total"] == 7
    for expected in ("duplicate", "price must be > 0", "unrecognised date", "could not convert",
                     "unknown campaign", "not a boolean", "column count"):
        assert expected in reasons


def test_csv_ingest_bronze_only_for_any_csv(client):
    r = upload(client, "people.csv", b"name,age\nada,36\nalan,41\n", run_pipeline=False)
    assert r.status_code == 202
    job_id = r.json()["job_id"]
    job = client.get(f"/jobs/{job_id}").json()
    assert job["status"] == "succeeded"
    assert list(job["stages"]) == ["bronze"]
    rows = client.get(f"/csv/{job_id}/rows").json()["rows"]
    assert rows[1]["data"] == {"name": "alan", "age": "41"}


def test_csv_ingest_validation_errors(client):
    assert upload(client, "notes.txt", b"a,b\n1,2\n").status_code == 400            # not .csv
    assert upload(client, "empty.csv", b"").status_code == 400                       # empty
    assert upload(client, "header.csv", b"a,b\n").status_code == 400                 # no rows
    r = upload(client, "people.csv", b"name,age\nada,36\n")                          # wrong columns
    assert r.status_code == 400
    assert "run_pipeline=false" in r.json()["detail"]


def test_csv_lookups_404(client):
    assert client.get("/csv/does-not-exist/rows").status_code == 404
    assert client.get("/csv/does-not-exist/rejected").status_code == 404


# ---------------------------------------------------------------
# /jobs
# ---------------------------------------------------------------
def test_jobs_list_get_rerun(client, sample_csv):
    job_id = upload(client, "demand_sample.csv", sample_csv).json()["job_id"]

    assert job_id in [j["id"] for j in client.get("/jobs").json()]
    assert client.get("/jobs/nope").status_code == 404

    r = client.post(f"/jobs/{job_id}/rerun")
    assert r.status_code == 202
    job = client.get(f"/jobs/{job_id}").json()
    assert job["status"] == "succeeded"
    assert job["stages"]["silver"]["result"]["clean_rows"] == 500


def test_rerun_on_non_demand_csv_fails_cleanly(client):
    job_id = upload(client, "people.csv", b"name,age\nada,36\n", run_pipeline=False).json()["job_id"]
    # rerun adds silver + gold, but this CSV lacks the demand columns -> job fails with a clear reason
    r = client.post(f"/jobs/{job_id}/rerun")
    assert r.status_code == 202
    job = client.get(f"/jobs/{job_id}").json()
    assert job["status"] == "failed"
    assert "missing required columns" in job["stages"]["silver"]["error"]
    assert client.post("/jobs/nope/rerun").status_code == 404


def test_delete_job_removes_all_layers(client, errors_csv):
    job_id = upload(client, "demand_with_errors.csv", errors_csv).json()["job_id"]
    assert client.get(f"/jobs/{job_id}").json()["status"] == "succeeded"

    r = client.delete(f"/jobs/{job_id}")
    assert r.status_code == 200
    # blobs: raw csv + clean.jsonl + rejected.jsonl + monthly summary csv + ml_features csv
    assert r.json()["deleted"] == {"bronze_rows": 12, "silver_rows": 5, "gold_docs": 4, "blobs": 5}

    assert client.get(f"/jobs/{job_id}").status_code == 404
    assert client.get(f"/csv/{job_id}/rows").status_code == 404
    assert client.get(f"/csv/{job_id}/rejected").status_code == 404
    assert client.get("/gold/summary", params={"upload_id": job_id}).json() == []
    assert client.delete(f"/jobs/{job_id}").status_code == 404


def test_check_page_is_served(anon):
    r = anon.get("/check")
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("text/html")
    assert "<title>System Check</title>" in r.text


def test_upload_endpoint_handles_missing_values(client):
    """POST /upload: the assignment's endpoint name, with a file full of gaps and messy values."""
    data = (SAMPLE_DIR / "demand_with_missing.csv").read_bytes()
    r = client.post("/upload", files={"file": ("demand_with_missing.csv", data, "text/csv")})
    assert r.status_code == 202
    job_id = r.json()["job_id"]
    job = client.get(f"/jobs/{job_id}").json()
    assert job["status"] == "succeeded", job.get("error")

    silver = job["stages"]["silver"]["result"]
    assert silver["clean_rows"] == 4 and silver["rejected_rows"] == 2
    assert silver["rows_with_imputed_values"] == 2
    assert silver["imputed_values"]["Discount"] == 1 and silver["imputed_values"]["Stock_Availability"] == 1

    imputed = client.get(f"/csv/{job_id}/silver", params={"imputed_only": True}).json()
    assert imputed["count"] == 2
    assert all(row["imputed_fields"] for row in imputed["rows"])

    rejected = client.get(f"/csv/{job_id}/rejected").json()["rows"]
    assert [r["reason"] for r in rejected] == [
        "ValueError: missing value in required field 'Price'",
        "ValueError: missing value in required field 'Demand'",
    ]

    r = client.get(f"/gold/{job_id}/ml-features")
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("text/csv")
    lines = r.text.strip().splitlines()
    assert lines[0].startswith("date,product_id,year,month") and lines[0].endswith(",demand")
    assert len(lines) == 1 + 4
    assert client.get("/gold/nope/ml-features").status_code == 404

    client.delete(f"/jobs/{job_id}")
