from src.transformations.merge_updates import merge_sales, KEY
from src.utils.spark_session import get_spark

spark = get_spark("ApplyUpdates")
path = "data/silver/sales"
updates = spark.read.parquet("data/raw/updates.parquet")

before = spark.read.format("delta").load(path).count()
metrics = merge_sales(spark, path, updates)
result = spark.read.format("delta").load(path)
after = result.count()

print("Rows before:", before)
print("Inserted:", metrics["numTargetRowsInserted"], "| Updated:", metrics["numTargetRowsUpdated"])
print("Rows after:", after)
print("Duplicate keys after:", after - result.select(*KEY).distinct().count())
spark.stop()
