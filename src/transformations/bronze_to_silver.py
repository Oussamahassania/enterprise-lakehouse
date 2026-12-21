from pyspark.sql import SparkSession, functions as F


def transform(bronze):
    """Apply the Silver rules and return the three tables."""
    df = bronze.dropDuplicates()
    for c in ["InvoiceNo", "StockCode", "Description", "Country"]:
        df = df.withColumn(c, F.trim(F.col(c)))
    df = df.fillna({"Description": "UNKNOWN"})
    df = df.withColumn("LineTotal", F.round(F.col("Quantity") * F.col("UnitPrice"), 2))

    is_cancel = F.col("InvoiceNo").startswith("C")
    is_valid = (F.col("Quantity") > 0) & (F.col("UnitPrice") > 0)
    return {
        "cancellations": df.filter(is_cancel),
        "sales": df.filter(~is_cancel & is_valid),
        "rejected": df.filter(~is_cancel & ~is_valid),
    }


def main():
    spark = SparkSession.builder.appName("BronzeToSilver").master("local[2]").getOrCreate()
    bronze = spark.read.parquet("data/bronze/online_retail.parquet")

    total = 0
    for name, table in transform(bronze).items():
        path = f"data/silver/{name}"
        table.write.mode("overwrite").parquet(path)
        count = spark.read.parquet(path).count()
        total += count
        print(f"{name}: {count}")

    print("Duplicates removed:", bronze.count() - total)
    spark.stop()


if __name__ == "__main__":  # runs only when you execute this file, not when a test imports it
    main()
