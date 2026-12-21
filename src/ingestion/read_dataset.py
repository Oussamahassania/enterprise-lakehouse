
import pandas as pd
from pyspark.sql import SparkSession

# STEP 1: Read Excel
excel_path = "data/raw/online+retail/Online Retail.xlsx"

pandas_df = pd.read_excel(excel_path)

print("Excel dataset loaded successfully.")
print("Number of records:", len(pandas_df))


# STEP 2: Set the data types explicitly
text_columns = ["InvoiceNo", "StockCode", "Description", "Country"]
for column in text_columns:
    pandas_df[column] = pandas_df[column].astype("string")  # empty cells stay null

# CustomerID is an identifier with missing values; this avoids values like 17850.0
pandas_df["CustomerID"] = pandas_df["CustomerID"].astype("Int64").astype("string")

# STEP 3: Convert to Parquet
parquet_path = "data/bronze/online_retail.parquet"

pandas_df.to_parquet(
    parquet_path,
    index=False,
    coerce_timestamps="us",          # Spark can't read nanosecond timestamps
    allow_truncated_timestamps=True
)


# STEP 4: Start Spark
spark = (
    SparkSession.builder
    .appName("OnlineRetailExploration")
    .master("local[2]")
    .getOrCreate()
)


# STEP 5: Read Parquet directly
df = spark.read.parquet(parquet_path)


# STEP 6: Explore the dataset
print("\nFirst 10 records:")
df.show(10, truncate=False)

print("\nDataset schema:")
df.printSchema()

print("\nTotal records:", df.count())


# STEP 7: Stop Spark
spark.stop()

