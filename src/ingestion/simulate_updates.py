import os
from pyspark.sql import functions as F
from src.utils.spark_session import get_spark

OUT = "data/raw/updates.parquet"
if os.path.exists(OUT):
    raise SystemExit(f"{OUT} already exists. Delete it to simulate a new batch.")

spark = get_spark("SimulateUpdates")
sales = spark.read.format("delta").load("data/silver/sales")

# 100 existing lines with a corrected quantity
corrections = (
    sales.orderBy("InvoiceNo", "StockCode", "LineNo").limit(100)
    .withColumn("Quantity", F.col("Quantity") + 1)
    .withColumn("LineTotal", F.round(F.col("Quantity") * F.col("UnitPrice"), 2))
)

# 50 brand-new lines (new invoice numbers, so their keys don't exist yet)
new_lines = (
    sales.orderBy(F.desc("InvoiceNo"), "StockCode", "LineNo").limit(50)
    .withColumn("InvoiceNo", F.concat(F.lit("N"), F.col("InvoiceNo")))
)

updates = corrections.unionByName(new_lines)
updates.write.parquet(OUT)
print("Update file written:", spark.read.parquet(OUT).count(), "lines")
spark.stop()
