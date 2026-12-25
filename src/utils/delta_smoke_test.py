from src.utils.spark_session import get_spark

spark = get_spark("DeltaSmokeTest")
path = "/tmp/delta_smoke"

spark.createDataFrame([(1, "a"), (2, "b")], ["id", "name"]).write.format("delta").mode("overwrite").save(path)
spark.createDataFrame([(3, "c")], ["id", "name"]).write.format("delta").mode("append").save(path)

print("Current version:")
spark.read.format("delta").load(path).show()

print("Version 0 (time travel):")
spark.read.format("delta").option("versionAsOf", 0).load(path).show()

print("History:")
spark.sql(f"DESCRIBE HISTORY delta.`{path}`").select("version", "operation").show()

spark.stop()
