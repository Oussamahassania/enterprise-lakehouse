## Architecture

```mermaid
flowchart LR
    A[Excel source] --> B[Bronze: raw Parquet]
    B --> C[Silver: sales, cancellations, rejected]
    C --> D[Gold: monthly revenue, products, customers]
    D --> E[SQL analytics]
```

## Key decisions
- Bronze keeps the data unchanged, including its problems.
- Silver removes 5,268 duplicates and separates cancellations and rejected rows instead of deleting them.
- Gold figures are net of cancellations, after I found that gross figures overstated top customers.
- Rows without CustomerID are kept, since they are real sales.

## Run
python src/run_pipeline.py
Requires Java 17+ and the pinned versions in requirements.txt (PySpark 4.1 + delta-spark 4.3).
Scripts need the project root on the path: `PYTHONPATH=. python <script>` (the pipeline runner sets it for you).

## Delta Lake (v3.0)
- Silver is stored as Delta tables: ACID writes, schema enforcement, full version history.
- `LineNo` surrogate key: `(InvoiceNo, StockCode)` is not unique in the source (5,276 rows share a key), so lines are numbered within each invoice and product.
- `MERGE` applies an update file of corrected and new lines without duplicates. Re-applying the same file changes nothing.
- Time travel and `RESTORE` roll Silver back to any earlier version.
- Known limit: a full pipeline run rebuilds Silver from Bronze and discards merged updates. The next design step is to land updates in Bronze first.
- Gold tables are Delta too. Bronze stays raw Parquet for now.
- Tests share one Delta-enabled Spark session (`tests/conftest.py`). Don't add scripts named `*_test.py` that start Spark at import time, because pytest imports them and Spark can't add the Delta jar afterwards.
