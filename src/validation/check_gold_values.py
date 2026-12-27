from src.utils.spark_session import get_spark

spark = get_spark("GoldValues")
gold = lambda name: spark.read.format("delta").load(f"data/gold/{name}")

cake = gold("products").filter("StockCode = '22423'").first()
customer = gold("customers").filter("CustomerID = '14646'").first()
nov = gold("monthly_revenue").filter("month = '2011-11'").first()

assert cake.net_revenue == 164459.49, cake.net_revenue
assert customer.net_spent == 279489.02, customer.net_spent
assert nov.net_revenue == 1456145.8, nov.net_revenue
assert gold("monthly_revenue").count() == 13
print("GOLD VALUES IDENTICAL to the Parquet version")
spark.stop()
