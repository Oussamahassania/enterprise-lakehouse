from src.utils.bronze import read_bronze_initial
from src.utils.spark_session import get_spark
from pyspark.sql import SparkSession, Window, functions as F


def transform(bronze):
    """Apply the Silver rules and return the three tables."""
    df = bronze.dropDuplicates()
    for c in ["InvoiceNo", "StockCode", "Description", "Country"]:
        df = df.withColumn(c, F.trim(F.col(c)))
    df = df.fillna({"Description": "UNKNOWN"})
    df = df.withColumn("LineTotal", F.round(F.col("Quantity") * F.col("UnitPrice"), 2))

    # Surrogate line key: the source has none, and (InvoiceNo, StockCode) is not unique
    key = Window.partitionBy("InvoiceNo", "StockCode").orderBy(
        "Quantity", "UnitPrice", "InvoiceDate", "Description", "CustomerID", "Country"
    )
    df = df.withColumn("LineNo", F.row_number().over(key))

    is_cancel = F.col("InvoiceNo").startswith("C")
    is_valid = (F.col("Quantity") > 0) & (F.col("UnitPrice") > 0)
    return {
        "cancellations": df.filter(is_cancel),
        "sales": df.filter(~is_cancel & is_valid),
        "rejected": df.filter(~is_cancel & ~is_valid),
    }


def main():
    spark = get_spark("BronzeToSilver")
    bronze = read_bronze_initial(spark)

    total = 0
    for name, table in transform(bronze).items():
        path = f"data/silver/{name}"
        table.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path)
        count = spark.read.format("delta").load(path).count()
        total += count
        print(f"{name}: {count}")

    print("Duplicates removed:", bronze.count() - total)
    spark.stop()


if __name__ == "__main__":
    main()
