import json
import sys
from pyspark.sql import functions as F
from src.utils.spark_session import get_spark

TABLES = {
    "data/silver/sales": ["Quantity", "LineTotal"],
    "data/silver/cancellations": ["Quantity", "LineTotal"],
    "data/silver/rejected": ["Quantity", "LineTotal"],
    "data/gold/monthly_revenue": ["gross_revenue", "net_revenue"],
    "data/gold/products": ["net_units", "net_revenue"],
    "data/gold/customers": ["orders", "net_spent"],
}

spark = get_spark("Fingerprint")
result = {}
for path, columns in TABLES.items():
    fmt = "delta" if path.startswith("data/silver") else "parquet"
    row = spark.read.format(fmt).load(path).agg(
        F.count("*").alias("rows"),
        *[F.round(F.sum(c), 2).alias(c) for c in columns],
    ).first()
    result[path] = row.asDict()
spark.stop()

with open(sys.argv[1], "w") as f:
    json.dump(result, f, indent=2, sort_keys=True)
print("Fingerprint saved to", sys.argv[1])
