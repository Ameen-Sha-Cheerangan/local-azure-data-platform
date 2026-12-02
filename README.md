# Local Azure-style Data Platform

A FastAPI service that uploads files to **Azure Blob Storage**, ingests CSVs into **Azure Cosmos DB**, and refines them through a **medallion pipeline** (bronze → silver → gold).

It runs fully offline against the official emulators (Azurite and the Cosmos DB emulator). Switching to real Azure is a matter of changing environment variables; no code changes are needed.

**New to these ideas?** Open [docs/index.html](docs/index.html) in a browser. It is a guide that explains each concept, traces one CSV row through every layer, lets you try the role rules and decode a login token, and walks you through running the project.

## How it works

### What happens when you upload a CSV

Every request is checked in this order: a valid login token, then a high enough role, then a usable file. The API replies as soon as the job is created, and the three layers are built in the background.

```mermaid
flowchart TD
    A["Client sends POST /csv/ingest<br/>with a Bearer token and a CSV file"] --> B{"Valid token?"}
    B -- no --> E401["401 Unauthorized"]
    B -- yes --> C{"Role is ingestor<br/>or admin?"}
    C -- no --> E403["403 Forbidden"]
    C -- yes --> D{"Usable CSV?<br/>.csv name, UTF-8, header,<br/>at least one row, demand columns"}
    D -- no --> E400["400 Bad Request"]
    D -- yes --> J["Create job in Cosmos ingestion_jobs<br/>status: queued"]
    J --> R["202 Accepted + job_id"]
    R -. "client polls" .-> P["GET /jobs/{job_id}"]

    J -- "background task" --> BR
    subgraph job["Background job"]
        BR["Bronze<br/>store raw file + one doc per row"] --> SI["Silver<br/>clean, type, validate, dedupe"]
        SI --> GO["Gold<br/>monthly summary per product"]
    end
    GO --> OK["status: succeeded"]
    BR -. "error" .-> F["status: failed<br/>stage, error and traceback saved"]
    SI -. "error" .-> F
    GO -. "error" .-> F

    classDef deny fill:#fbe3e0,stroke:#b12a20,color:#5c1510
    classDef ok fill:#dff2e6,stroke:#1b7343,color:#0f3d24
    classDef bronze fill:#f6e9dd,stroke:#9a5a26,color:#3b2412
    classDef silver fill:#e7ecf1,stroke:#5f6f80,color:#1f2a35
    classDef gold fill:#f8efd2,stroke:#9a7106,color:#3d2d02
    class E401,E403,E400,F deny
    class R,OK ok
    class BR bronze
    class SI silver
    class GO gold
```

### Where the data lives at each layer

```mermaid
flowchart LR
    CSV(["Uploaded CSV"])

    subgraph Bronze["Bronze: raw, never changed"]
        B1["Blob<br/>bronze/raw/{upload_id}/file.csv<br/>exact bytes as uploaded"]
        B2["Cosmos bronze_rows<br/>one doc per row, values as text<br/>partition key /upload_id"]
    end

    subgraph Silver["Silver: clean"]
        S1["Blob<br/>silver/{upload_id}/clean.jsonl<br/>typed, validated, deduplicated"]
        S2["Blob<br/>silver/{upload_id}/rejected.jsonl<br/>bad rows + the reason"]
    end

    subgraph Gold["Gold: summarised"]
        G1["Cosmos gold_demand_summary<br/>one doc per product per month<br/>partition key /product_id"]
        G2["Blob<br/>gold/{upload_id}/demand_monthly_summary.csv"]
    end

    CSV --> B1
    CSV --> B2
    B1 --> S1
    B1 --> S2
    S1 --> G1
    S1 --> G2

    classDef bronze fill:#f6e9dd,stroke:#9a5a26,color:#3b2412
    classDef silver fill:#e7ecf1,stroke:#5f6f80,color:#1f2a35
    classDef gold fill:#f8efd2,stroke:#9a7106,color:#3d2d02
    class B1,B2 bronze
    class S1,S2 silver
    class G1,G2 gold
```

Silver is rebuilt from the bronze **file**, so `POST /jobs/{job_id}/rerun` can recompute silver and gold after a rule change without uploading again.

Every upload is tracked as a **job** in Cosmos (`ingestion_jobs`), with per-stage status, results and errors.

Every endpoint except `/`, `/health` and `/check` requires a login token, and each one requires a minimum **role** (see [Roles and permissions](#roles-and-permissions-rbac)).

## Project layout

```
app/
  config.py         Azure configuration (env vars / .env, emulator defaults)
  clients.py        Blob + Cosmos clients, container creation
  auth.py           login, JWT tokens, password hashing, roles, user management
  main.py           FastAPI endpoints
  jobs.py           job tracking + stage runner
  pipeline/
    bronze.py       CSV validation, raw upload, batched Cosmos writes
    silver.py       typing, business rules, dedupe, rejected rows
    gold.py         monthly aggregates -> Cosmos + CSV
scripts/ingest_csv.py   run the same pipeline from the command line
app/static/check.html   the /check page: runs every endpoint from the browser
tests/                  unit, endpoint and RBAC tests (98 tests)
sample_data/            500-row sample + a CSV with deliberate errors
docker-compose.yml      Azurite + Cosmos DB emulator
```

## Setup

**1. Start the emulators**

```bash
docker compose up -d
```

If you already started `azurite` / `cosmos-emulator` containers by hand, use those instead; the ports are the same.

**2. Install dependencies** (run every command from the repository root)

```bash
python -m venv .venv
.venv\Scripts\activate          # Windows  (Linux/macOS: source .venv/bin/activate)
pip install -r requirements.txt
```

**3. Run the API**

```bash
uvicorn app.main:app --reload
```

Open the interactive docs at http://127.0.0.1:8000/docs. Click **Authorize** and log in as `admin` / `admin123` (the default first admin, created on startup).

**4. Check that everything works**

Open http://127.0.0.1:8000/check and click **Run all checks**, or go to `/check?run=1` to start straight away. In about 10 seconds the page runs 24 real checks:
- both connections
- login, plus refusal of a wrong password, a missing token and a forged token
- file upload, list, download and delete
- a 22-row CSV through bronze, silver and gold (the gold totals must match the CSV)
- the role rules

Each check shows pass or fail with details, and the page deletes everything it created when it finishes.

## Roles and permissions (RBAC)

Each role includes everything the roles below it can do: `viewer` < `analyst` < `ingestor` < `admin`.

| Minimum role | Endpoints |
|---|---|
| none (public) | `GET /`, `GET /health`, `POST /auth/token` |
| any logged-in user | `GET /auth/me` |
| `viewer` | `GET /gold/summary`, `GET /jobs`, `GET /jobs/{id}` |
| `analyst` | `GET /files`, `GET /files/{name}`, `GET /csv/{id}/rows`, `GET /csv/{id}/rejected` |
| `ingestor` | `POST /files`, `POST /csv/ingest`, `POST /jobs/{id}/rerun` |
| `admin` | `DELETE /files/{name}`, `DELETE /jobs/{id}`, `GET/POST /users`, `PATCH/DELETE /users/{username}` |

How it works ([app/auth.py](app/auth.py)):

1. `POST /auth/token` with `username` and `password` form fields. The password is checked against a salted PBKDF2 hash stored in the Cosmos `users` container; plain passwords are never stored.
2. The server returns a JWT signed with `JWT_SECRET` (HS256), valid for `TOKEN_TTL_MINUTES`.
3. The client sends `Authorization: Bearer <token>` on every request.
4. Each endpoint declares `Depends(require_role("analyst"))` or similar. That check verifies the signature and expiry, then loads the user from Cosmos and compares roles. A missing or invalid token gets **401**; a valid token with too low a role gets **403**.

The role is read from the database on every request, not trusted from the token. So promoting, demoting or deleting a user takes effect immediately, without waiting for their token to expire.

Uploads and ingest jobs record who made them (`uploaded_by` on blobs, `owner` on jobs).

**Before sharing this beyond your machine,** set your own `JWT_SECRET` and `BOOTSTRAP_ADMIN_PASSWORD` in `.env`. The defaults are for local development only.

## Configuration (Azure)

All settings live in [app/config.py](app/config.py) and come from environment variables or a `.env` file. Copy [.env.example](.env.example) to `.env` to change them. The defaults point at the emulators. To use real Azure, set these:

| Variable | Real Azure value |
|---|---|
| `AZURE_STORAGE_CONNECTION_STRING` | Storage account → Access keys → connection string |
| `COSMOS_ENDPOINT` | `https://<account>.documents.azure.com:443/` |
| `COSMOS_KEY` | Cosmos account → Keys → primary key |

The containers (blob and Cosmos) and the Cosmos database are created automatically on first use.

## API endpoints

| Method | Path | Purpose |
|---|---|---|
| GET | `/health` | Checks the Blob Storage and Cosmos DB connections (returns 503 if either is down) |
| **Auth and users** | | |
| POST | `/auth/token` | Log in with `username` and `password` form fields; returns a bearer token |
| GET | `/auth/me` | Who am I, and which roles can I act as |
| GET / POST | `/users` | List users, or create one with `{username, password, role}` (admin) |
| PATCH / DELETE | `/users/{username}` | Change a user's role, or delete them (admin) |
| **Files (Blob Storage)** | | |
| POST | `/files` | Upload any file to the `uploads` container (`?overwrite=true` to replace) |
| GET | `/files` | List uploaded files (`?prefix=`) |
| GET | `/files/{name}` | Download a file |
| DELETE | `/files/{name}` | Delete a file |
| **CSV ingestion** | | |
| POST | `/csv/ingest` | Upload a CSV. It is validated immediately, then ingested in the background. Returns `202` with a `job_id`. `?run_pipeline=false` ingests any CSV into bronze only |
| GET | `/csv/{upload_id}/rows` | Raw bronze rows from Cosmos (`?limit=&offset=`) |
| GET | `/csv/{upload_id}/rejected` | Rows the silver step rejected, with the reason |
| **Jobs** | | |
| GET | `/jobs` | Recent ingestion jobs |
| GET | `/jobs/{job_id}` | Job status, per-stage results and errors |
| POST | `/jobs/{job_id}/rerun` | Rebuild silver + gold from the stored bronze file |
| DELETE | `/jobs/{job_id}` | Delete a job and everything it produced in every layer (admin) |
| **Gold** | | |
| GET | `/gold/summary` | Monthly summary from Cosmos (`?upload_id=&product_id=&year_month=YYYY-MM`) |

### Try it with curl

```bash
curl http://127.0.0.1:8000/health

# log in, keep the token
curl -d "username=admin&password=admin123" http://127.0.0.1:8000/auth/token
# -> {"access_token": "eyJhbGciOi...", "token_type": "bearer", ...}
TOKEN=eyJhbGciOi...
AUTH="Authorization: Bearer $TOKEN"

curl -H "$AUTH" -F "file=@README.md" http://127.0.0.1:8000/files
curl -H "$AUTH" http://127.0.0.1:8000/files

curl -H "$AUTH" -F "file=@demand_forecasting_data.csv" http://127.0.0.1:8000/csv/ingest
# -> {"job_id": "20261201T163310-1011537a", "status": "queued", ...}

curl -H "$AUTH" http://127.0.0.1:8000/jobs/20261201T163310-1011537a
curl -H "$AUTH" "http://127.0.0.1:8000/gold/summary?upload_id=20261201T163310-1011537a&product_id=P001"

# create a read-only user
curl -H "$AUTH" -H "Content-Type: application/json" \
     -d '{"username":"alice","password":"alice-pass","role":"viewer"}' http://127.0.0.1:8000/users
```

### Error responses

| Case | Status |
|---|---|
| No token, or an invalid, forged or expired token | 401 |
| Valid token, but the role is too low | 403 |
| Empty file, non-`.csv` file on `/csv/ingest`, unreadable CSV, or missing demand columns | 400 |
| File already exists without `?overwrite=true` | 409 |
| File larger than `MAX_UPLOAD_MB` (default 50) | 413 |
| Invalid query parameter (for example `year_month=2023/01`) | 422 |
| Blob Storage or Cosmos DB unreachable (`/health`) | 503 |

## Silver cleaning rules

Rows that break a rule go to `rejected.jsonl` with the reason; they are never silently dropped.

- Date must be a valid ISO date (`YYYY-MM-DD`).
- Numbers must parse; price and competitor price must be > 0; discount must be in [0, 1); counts must not be negative.
- `Marketing_Campaign` must be one of Email, None, Radio, Social Media, TV. `Seasonal_Trend` must be one of Spring, Summer, Fall, Winter.
- `Public_Holiday` must be true/false (also accepts 1/0 and yes/no).
- A row must have the same number of columns as the header.
- Exact duplicate rows are removed.

Added columns: `year_month`, `final_price` (price after discount), `price_gap_vs_competitor`.

## Tests

The emulators must be running.

```bash
pytest
```

- `tests/test_cleaning.py`: CSV parsing, cleaning rules and aggregation (no emulators needed).
- `tests/test_api.py`: every endpoint, including uploads, conflicts, size limits, the full pipeline (gold totals are checked against the source CSV), rejected rows, bronze-only ingest, validation errors and job reruns.
- `tests/test_auth.py`: password hashing, forged and expired tokens, login, a matrix that calls 13 endpoints as each of the 4 roles, and user management (role changes and deletions take effect immediately).

The endpoint tests use separate containers and a separate database (`test-*`, `day2_lab_test`), which are deleted when the tests finish.

## Command-line ingest

```bash
python -m scripts.ingest_csv demand_forecasting_data.csv
```

The full 35,000-row dataset takes about 1.5 minutes on the emulator. Rows are written to Cosmos in transactional batches of 100.

The command-line script talks to Azure directly, not through the API, so it doesn't need a login. Its jobs are recorded with `owner: "cli"`.
