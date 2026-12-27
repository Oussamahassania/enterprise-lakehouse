from src.utils.spark_session import get_spark

spark = get_spark("CheckBronze")
bronze = spark.read.format("delta").load("data/bronze/online_retail")
print("Total rows:", bronze.count())
bronze.groupBy("BatchId").count().show()
spark.stop()
