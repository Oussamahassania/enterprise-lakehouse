import pandas as pd
from pyspark.sql import functions as F
from src.utils.spark_session import get_spark

EXCEL_PATH = "data/raw/online+retail/Online Retail.xlsx"
STAGING_PATH = "data/raw/online_retail.parquet"
BRONZE_PATH = "data/bronze/online_retail"
BATCH_ID = 1  # the initial Excel load; update files will use 2, 3, ...

# STEP 1: Read Excel
pandas_df = pd.read_excel(EXCEL_PATH)
print("Excel dataset loaded successfully.")
print("Number of records:", len(pandas_df))

# STEP 2: Identifiers and text must be strings
for column in ["InvoiceNo", "StockCode", "Description", "Country"]:
    pandas_df[column] = pandas_df[column].astype("string")
pandas_df["CustomerID"] = pandas_df["CustomerID"].astype("Int64").astype("string")

# STEP 3: Staging Parquet (Spark can't read Excel directly)
pandas_df.to_parquet(STAGING_PATH, index=False, coerce_timestamps="us", allow_truncated_timestamps=True)

# STEP 4: Load into Bronze (Delta) as batch 1
spark = get_spark("BronzeIngest")
bronze = (
    spark.read.parquet(STAGING_PATH)
    .withColumn("LineNo", F.lit(None).cast("int"))   # only update batches carry a LineNo
    .withColumn("BatchId", F.lit(BATCH_ID))
    .withColumn("LoadedAt", F.current_timestamp())
)
(
    bronze.write.format("delta").mode("overwrite")
    .option("replaceWhere", f"BatchId = {BATCH_ID}")  # replaces batch 1 only
    .save(BRONZE_PATH)
)

loaded = spark.read.format("delta").load(BRONZE_PATH).filter(f"BatchId = {BATCH_ID}").count()
print(f"Bronze batch {BATCH_ID} rows:", loaded)
spark.stop()
