import subprocess
import sys
import time

STEPS = [
    ("Bronze: ingest Excel to Parquet", "src/ingestion/read_dataset.py"),
    ("Silver: clean and split", "src/transformations/bronze_to_silver.py"),
    ("Validation: Silver quality gate", "src/validation/check_silver.py"),
    ("Gold: business tables", "src/transformations/silver_to_gold.py"),
    ("Analytics: SQL queries", "src/analytics/queries.py"),
]

for label, script in STEPS:
    print(f"\n=== {label} ===")
    start = time.time()
    # check=True raises an error if the script fails, so later steps never run on bad data
    subprocess.run([sys.executable, script], check=True)
    print(f"Done in {time.time() - start:.0f}s")

print("\nPipeline finished.")
