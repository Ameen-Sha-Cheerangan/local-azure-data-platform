"""
Ingest a CSV from the command line (same code path as POST /csv/ingest, without the API).

  python -m scripts.ingest_csv demand_forecasting_data.csv
  python -m scripts.ingest_csv some_other.csv --bronze-only
"""

import argparse
import json
from pathlib import Path

from app.jobs import create_job, new_upload_id, run_job
from app.pipeline.bronze import parse_csv, safe_filename


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("csv_path", type=Path)
    parser.add_argument("--bronze-only", action="store_true", help="skip silver + gold")
    args = parser.parse_args()

    data = args.csv_path.read_bytes()
    parse_csv(data)  # fail fast on an unusable file

    upload_id = new_upload_id()
    stages = ["bronze"] if args.bronze_only else ["bronze", "silver", "gold"]
    create_job(upload_id, safe_filename(args.csv_path.name), len(data), stages)
    print(f"upload_id: {upload_id}  stages: {stages}")

    job = run_job(upload_id, data, args.csv_path.name)
    for name, stage in job["stages"].items():
        result = {k: v for k, v in stage.get("result", {}).items() if k not in ("columns", "rejected_sample")}
        print(f"  {name:7} {stage['status']:10} {stage.get('error') or json.dumps(result)}")
    print(f"status: {job['status']}")
    raise SystemExit(0 if job["status"] == "succeeded" else 1)


if __name__ == "__main__":
    main()
