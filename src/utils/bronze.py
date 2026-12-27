BRONZE_PATH = "data/bronze/online_retail"


def read_bronze_initial(spark):
    """Batch 1 (the Excel load) without the technical columns, as Silver expects it."""
    return (
        spark.read.format("delta").load(BRONZE_PATH)
        .filter("BatchId = 1")
        .drop("BatchId", "LoadedAt", "LineNo")
    )
