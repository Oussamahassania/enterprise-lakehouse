from pyspark.sql import functions as F
from src.utils.spark_session import get_spark

spark = get_spark("KeyConflicts")
sales = spark.read.format("delta").load("data/silver/sales")

groups = (
    sales.groupBy("InvoiceNo", "StockCode")
    .agg(
        F.count("*").alias("lines"),
        F.countDistinct("Quantity").alias("n_qty"),
        F.countDistinct("UnitPrice").alias("n_price"),
        F.countDistinct("Description").alias("n_desc"),
        F.countDistinct("CustomerID").alias("n_customer"),
        F.countDistinct("InvoiceDate").alias("n_date"),
    )
    .filter("lines > 1")
    .cache()
)

print("Keys with more than one line:", groups.count())
print("  ...where Quantity differs:   ", groups.filter("n_qty > 1").count())
print("  ...where UnitPrice differs:  ", groups.filter("n_price > 1").count())
print("  ...where Description differs:", groups.filter("n_desc > 1").count())
print("  ...where CustomerID differs: ", groups.filter("n_customer > 1").count())
print("  ...where InvoiceDate differs:", groups.filter("n_date > 1").count())

print("Examples:")
examples = groups.orderBy("InvoiceNo").limit(3).select("InvoiceNo", "StockCode")
sales.join(examples, ["InvoiceNo", "StockCode"]).select(
    "InvoiceNo", "StockCode", "Description", "Quantity", "UnitPrice", "CustomerID", "InvoiceDate"
).orderBy("InvoiceNo", "StockCode").show(truncate=False)
spark.stop()
