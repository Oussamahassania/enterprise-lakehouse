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
