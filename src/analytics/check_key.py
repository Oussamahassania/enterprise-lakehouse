from src.utils.spark_session import get_spark

spark = get_spark("KeyCheck")
sales = spark.read.format("delta").load("data/silver/sales")

total = sales.count()
distinct_keys = sales.select("InvoiceNo", "StockCode").distinct().count()
print("Total rows:", total)
print("Distinct (InvoiceNo, StockCode):", distinct_keys)
print("Rows sharing a key with another row:", total - distinct_keys)
spark.stop()
