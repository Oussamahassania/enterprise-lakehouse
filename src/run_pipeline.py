import json
import os
import subprocess
import sys
import time
from datetime import datetime

STEPS = [
    ("Bronze: ingest Excel to Parquet", "src/ingestion/read_dataset.py"),
    ("Silver: clean and split", "src/transformations/bronze_to_silver.py"),
    ("Validation: Silver quality gate", "src/validation/check_silver.py"),
    ("Gold: business tables", "src/transformations/silver_to_gold.py"),
    ("Analytics: SQL queries", "src/analytics/queries.py"),
]

run = {"started_at": datetime.now().isoformat(timespec="seconds"), "steps": [], "status": "success"}

for label, script in STEPS:
    print(f"\n=== {label} ===")
    start = time.time()
    # PYTHONPATH="." lets each script import from src.utils
    result = subprocess.run([sys.executable, script], env={**os.environ, "PYTHONPATH": "."})
    seconds = round(time.time() - start)
    ok = result.returncode == 0
    run["steps"].append({"step": label, "status": "ok" if ok else "failed", "seconds": seconds})
    print(f"{'Done' if ok else 'FAILED'} in {seconds}s")
    if not ok:
        run["status"] = f"failed at: {label}"
        break  # later steps must never run on bad data

run["finished_at"] = datetime.now().isoformat(timespec="seconds")

with open("data/run_log.jsonl", "a") as f:
    f.write(json.dumps(run) + "\n")

print(f"\nPipeline {run['status']}. Log written to data/run_log.jsonl")
sys.exit(0 if run["status"] == "success" else 1)
