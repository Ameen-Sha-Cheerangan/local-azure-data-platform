# Local Azure-style Data Platform

A FastAPI service that uploads files to **Azure Blob Storage**, ingests CSVs into **Azure Cosmos DB**, and refines them through a **medallion pipeline** (bronze → silver → gold).

It runs fully offline against the official emulators (Azurite and the Cosmos DB emulator). Switching to real Azure is a matter of changing environment variables; no code changes are needed.

**New to these ideas?** Open [docs/index.html](docs/index.html) in a browser. It is a guide that explains each concept, traces one CSV row through every layer, lets you try the role rules and decode a login token, and walks you through running the project.

## Assignment checklist

| Requirement | Where it is implemented |
|---|---|
| FastAPI `/upload` endpoint that accepts a CSV and uploads it to a Blob Storage container | `POST /upload` in [app/main.py](app/main.py) stores the file at `bronze/raw/{upload_id}/` in Blob Storage ([app/pipeline/bronze.py](app/pipeline/bronze.py)) |
| Pull the uploaded CSV from the blob container | Bronze stores the upload, then downloads it back from the container and processes what was stored. Silver also reads the file from Blob, not from the request |
| **Bronze:** raw data stored as-is | The original bytes in Blob; one Cosmos document per row with every value kept as text, plus lineage (`source_blob`, `ingested_at`) |
| **Silver:** handle missing values | Rows missing a key field (date, product, price, demand) are rejected with the reason. Other gaps are filled with documented defaults, and each row lists what was filled in `imputed_fields` ([rules](#silver-cleaning-rules)) |
| **Silver:** fix data types | Text becomes int, float, bool and ISO dates |
| **Silver:** standardise | Trimmed text, consistent category spelling (`tv` → `TV`, `autumn` → `Fall`), four date formats → `YYYY-MM-DD`, snake_case column names |
| **Silver:** remove duplicates | Exact duplicates are rejected as `duplicate row` |
| **Gold:** business-ready dataset | Monthly demand summary per product: totals, averages, holiday days, top campaign |
| **Gold:** ML-ready dataset | `ml_features.csv`: one row per sale, sorted by date; calendar features, price ratios, one-hot campaign, season and product columns; target `demand` last |
| Cosmos DB containers for the processed layers | `bronze_rows`, `silver_rows` and `gold_demand_summary` in database `day2_lab`, created automatically ([app/clients.py](app/clients.py)) |

## How it works

### What happens when you upload a CSV

Every request is checked in this order: a valid login token, then a high enough role, then a usable file. The API replies as soon as the job is created, and the three layers are built in the background.

```mermaid
flowchart TD
    A["Client sends POST /upload<br/>with a Bearer token and a CSV file"] --> B{"Valid token?"}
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
        BR["Bronze<br/>store file in Blob, pull it back,<br/>one doc per row"] --> SI["Silver<br/>fill missing values, standardise,<br/>fix types, validate, dedupe"]
        SI --> GO["Gold<br/>monthly business summary<br/>+ ML feature table"]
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
        S1["Blob<br/>silver/{upload_id}/clean.jsonl<br/>typed, standardised, deduplicated"]
        S3["Cosmos silver_rows<br/>one typed doc per clean row<br/>partition key /upload_id"]
        S2["Blob<br/>silver/{upload_id}/rejected.jsonl<br/>bad rows + the reason"]
    end

    subgraph Gold["Gold: business-ready and ML-ready"]
        G1["Cosmos gold_demand_summary<br/>one doc per product per month<br/>partition key /product_id"]
        G2["Blob<br/>gold/{upload_id}/demand_monthly_summary.csv"]
        G3["Blob<br/>gold/{upload_id}/ml_features.csv<br/>numeric features + target demand"]
    end

    CSV --> B1
    B1 -- "pulled back from Blob" --> B2
    B1 --> S1
    B1 --> S3
    B1 --> S2
    S1 --> G1
    S1 --> G2
    S1 --> G3

    classDef bronze fill:#f6e9dd,stroke:#9a5a26,color:#3b2412
    classDef silver fill:#e7ecf1,stroke:#5f6f80,color:#1f2a35
    classDef gold fill:#f8efd2,stroke:#9a7106,color:#3d2d02
    class B1,B2 bronze
    class S1,S2,S3 silver
    class G1,G2,G3 gold
```

Each layer has its own Cosmos container: `bronze_rows`, `silver_rows` and `gold_demand_summary`.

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
    bronze.py       CSV validation, raw upload to Blob, read back, batched Cosmos writes
    silver.py       missing values, standardising, typing, business rules, dedupe
    gold.py         monthly business summary -> Cosmos + CSV; ML feature table -> CSV
scripts/ingest_csv.py   run the same pipeline from the command line
app/static/check.html   the /check page: runs every endpoint from the browser
tests/                  unit, endpoint and RBAC tests (146 tests)
sample_data/            500-row sample, a CSV with invalid rows, a CSV with missing and messy values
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

Open http://127.0.0.1:8000/check and click **Run all checks**, or go to `/check?run=1` to start straight away. In about 10 seconds the page runs 27 real checks:
- both connections
- login, plus refusal of a wrong password, a missing token and a forged token
- file upload, list, download and delete
- a 23-row CSV sent to `POST /upload` and through bronze, silver and gold: silver must land in Cosmos typed, fill in a row with missing values, and reject 2 bad rows; gold totals must match the CSV; the ML table must be built
- the role rules

Each check shows pass or fail with details, and the page deletes everything it created when it finishes.

## Roles and permissions (RBAC)

Each role includes everything the roles below it can do: `viewer` < `analyst` < `ingestor` < `admin`.

| Minimum role | Endpoints |
|---|---|
| none (public) | `GET /`, `GET /health`, `POST /auth/token` |
| any logged-in user | `GET /auth/me` |
| `viewer` | `GET /gold/summary`, `GET /jobs`, `GET /jobs/{id}` |
| `analyst` | `GET /files`, `GET /files/{name}`, `GET /csv/{id}/rows`, `GET /csv/{id}/silver`, `GET /csv/{id}/rejected`, `GET /gold/{id}/ml-features` |
| `ingestor` | `POST /upload` (also `POST /csv/ingest`), `POST /files`, `POST /jobs/{id}/rerun` |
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
| POST | `/upload` | Upload a CSV. It is validated immediately, stored in Blob, then pulled back and processed into bronze, silver and gold in the background. Returns `202` with a `job_id`. `?run_pipeline=false` ingests any CSV into bronze only. `POST /csv/ingest` does the same |
| GET | `/csv/{upload_id}/rows` | Raw bronze rows from Cosmos (`?limit=&offset=`) |
| GET | `/csv/{upload_id}/silver` | Clean, typed silver rows from Cosmos (`?imputed_only=true` shows only rows where a value was filled in) |
| GET | `/csv/{upload_id}/rejected` | Rows the silver step rejected, with the reason |
| **Jobs** | | |
| GET | `/jobs` | Recent ingestion jobs |
| GET | `/jobs/{job_id}` | Job status, per-stage results and errors |
| POST | `/jobs/{job_id}/rerun` | Rebuild silver + gold from the stored bronze file |
| DELETE | `/jobs/{job_id}` | Delete a job and everything it produced in every layer (admin) |
| **Gold** | | |
| GET | `/gold/summary` | Monthly business summary from Cosmos (`?upload_id=&product_id=&year_month=YYYY-MM`) |
| GET | `/gold/{upload_id}/ml-features` | Download the ML-ready feature table as CSV |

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

curl -H "$AUTH" -F "file=@demand_forecasting_data.csv" http://127.0.0.1:8000/upload
# -> {"job_id": "20261201T163310-1011537a", "status": "queued", ...}

curl -H "$AUTH" http://127.0.0.1:8000/jobs/20261201T163310-1011537a
curl -H "$AUTH" "http://127.0.0.1:8000/csv/20261201T163310-1011537a/silver?limit=5"
curl -H "$AUTH" "http://127.0.0.1:8000/gold/summary?upload_id=20261201T163310-1011537a&product_id=P001"
curl -H "$AUTH" -o ml_features.csv http://127.0.0.1:8000/gold/20261201T163310-1011537a/ml-features

# create a read-only user
curl -H "$AUTH" -H "Content-Type: application/json" \
     -d '{"username":"alice","password":"alice-pass","role":"viewer"}' http://127.0.0.1:8000/users
```

### Error responses

| Case | Status |
|---|---|
| No token, or an invalid, forged or expired token | 401 |
| Valid token, but the role is too low | 403 |
| Empty file, non-`.csv` file on `/upload`, unreadable CSV, or missing demand columns | 400 |
| File already exists without `?overwrite=true` | 409 |
| File larger than `MAX_UPLOAD_MB` (default 50) | 413 |
| Invalid query parameter (for example `year_month=2023/01`) | 422 |
| Blob Storage or Cosmos DB unreachable (`/health`) | 503 |

## Silver cleaning rules

Rows that can't be used go to `rejected.jsonl` with the reason; they are never silently dropped.

**Missing values.** A cell counts as missing if it is empty, blank, `NA`, `N/A`, `NaN` or `null`. (`None` is a real campaign value, not a gap.)

| Column | If missing |
|---|---|
| `Date`, `Product_ID`, `Price`, `Demand` | Row rejected: `missing value in required field '...'` |
| `Marketing_Campaign` | `None` (no campaign ran) |
| `Marketing_Effect`, `Seasonal_Effect` | `1.0` (no effect) |
| `Seasonal_Trend` | Derived from the month (Dec–Feb Winter, Mar–May Spring, Jun–Aug Summer, Sep–Nov Fall) |
| `Discount` | `0.0` |
| `Competitor_Price` | The row's own price (no gap) |
| `Base_Sales`, `Stock_Availability` | Median of the values present in the file |
| `Public_Holiday` | `False` |

Every silver row has `imputed_fields`, listing the columns that were filled in (empty when nothing was). The job result counts them per column, and the ML table marks those rows with `had_missing_values = 1`.

**Standardising.**
- Text is trimmed, and product IDs are upper-cased.
- Categories are matched without regard to case or extra spaces, so `tv`, `Social media` and `autumn` become `TV`, `Social Media` and `Fall`.
- Dates are accepted as `YYYY-MM-DD`, `YYYY/MM/DD`, `DD-MM-YYYY` or `DD/MM/YYYY`, and stored as `YYYY-MM-DD`.
- Booleans are accepted as true/false, 1/0, yes/no or y/n.

**Validation.** A row is rejected if:
- its column count doesn't match the header
- a number doesn't parse
- price or competitor price is 0 or less
- discount is outside 0–1 (a discount of 1 is also rejected)
- a count is negative
- the campaign or season is unknown

**Duplicates.** Exact duplicate rows are rejected as `duplicate row`.

**Added columns:** `year_month`, `final_price` (price after discount) and `price_gap_vs_competitor`.

## Gold datasets

| Dataset | Grain | Stored in | For |
|---|---|---|---|
| Monthly demand summary | One row per product per month | Cosmos `gold_demand_summary` and `gold/{upload_id}/demand_monthly_summary.csv` | Dashboards and reports: total, average, minimum and maximum demand, average prices and discount, holiday days, top campaign |
| ML features | One row per sale, sorted by date | `gold/{upload_id}/ml_features.csv` | Training a demand model: `year`, `month`, `quarter`, `day_of_week`, `is_weekend`, `is_holiday`, price features, `price_ratio_vs_competitor`, one-hot `campaign_*`, `season_*` and `product_*` columns, and target `demand` as the last column |

Every ML column is numeric except `date` and `product_id`, so the file loads straight into pandas or scikit-learn. Because the rows are in date order, a time-based train/test split is a simple slice.

## Tests

The emulators must be running.

```bash
pytest
```

- `tests/test_cleaning.py`: CSV parsing, missing-value handling, standardising, validation rules, the monthly summary and the ML features (no emulators needed).
- `tests/test_api.py`: every endpoint, including `/upload` with a file full of gaps, uploads, conflicts, size limits, the full pipeline (gold totals are checked against the source CSV), silver in Cosmos, rejected rows, the ML download, bronze-only ingest, validation errors, job reruns and deletion.
- `tests/test_auth.py`: password hashing, forged and expired tokens, login, a matrix that calls 16 endpoints as each of the 4 roles, and user management (role changes and deletions take effect immediately).

The endpoint tests use separate containers and a separate database (`test-*`, `day2_lab_test`), which are deleted when the tests finish.

## Command-line ingest

```bash
python -m scripts.ingest_csv demand_forecasting_data.csv
```

The full 35,000-row dataset takes about 4.5 minutes on the emulator: about 1.5 minutes for bronze, about 2.5 for silver (both write 35,000 Cosmos documents in transactional batches of 100), and a few seconds for gold. Real Azure Cosmos DB with enough throughput is much faster.

The command-line script talks to Azure directly, not through the API, so it doesn't need a login. Its jobs are recorded with `owner: "cli"`.
