from src.utils.bronze import read_bronze_initial
from src.utils.spark_session import get_spark
import sys
import time
from pyspark.sql import SparkSession, functions as F

EXPECTED_TYPES = {
    "InvoiceNo": "string", "StockCode": "string", "Description": "string",
    "Quantity": "bigint", "InvoiceDate": "timestamp_ntz", "UnitPrice": "double",
    "CustomerID": "string", "Country": "string", "LineTotal": "double", "LineNo": "int",
}


def run_checks(sales, cancellations, rejected, bronze):
    """Run every quality rule and return the list of failed rule names."""
    failures = []

    def check(name, passed, detail=""):
        print(("PASS  " if passed else "FAIL  ") + name + (f"  ({detail})" if detail else ""))
        if not passed:
            failures.append(name)

    tables = {"sales": sales, "cancellations": cancellations, "rejected": rejected}

    # Structure
    for name, table in tables.items():
        check(f"{name}: columns and types are as expected", dict(table.dtypes) == EXPECTED_TYPES)

    # Content rules, one pass per table
    is_cancel = F.col("InvoiceNo").startswith("C")
    line_total_wrong = F.abs(F.col("LineTotal") - F.round(F.col("Quantity") * F.col("UnitPrice"), 2)) > 0.005
    untrimmed = (F.col("Description") != F.trim(F.col("Description"))) | (F.col("InvoiceNo") != F.trim(F.col("InvoiceNo")))

    stats = {}
    for name, table in tables.items():
        stats[name] = table.agg(
            F.count("*").alias("rows"),
            F.count(F.when(F.col("Quantity") <= 0, 1)).alias("qty_le_0"),
            F.count(F.when(F.col("UnitPrice") <= 0, 1)).alias("price_le_0"),
            F.count(F.when(is_cancel, 1)).alias("c_prefix"),
            F.count(F.when(line_total_wrong, 1)).alias("bad_line_total"),
            F.count(F.when(F.col("Description").isNull(), 1)).alias("null_desc"),
            F.count(F.when(untrimmed, 1)).alias("untrimmed"),
        ).first()

    s, c, r = stats["sales"], stats["cancellations"], stats["rejected"]

    check("sales: not empty", s.rows > 0)
    check("sales: no Quantity <= 0", s.qty_le_0 == 0, f"{s.qty_le_0} found")
    check("sales: no UnitPrice <= 0", s.price_le_0 == 0, f"{s.price_le_0} found")
    check("sales: no InvoiceNo starting with C", s.c_prefix == 0, f"{s.c_prefix} found")
    check("cancellations: all InvoiceNo start with C", c.c_prefix == c.rows)
    check("rejected: no InvoiceNo starting with C", r.c_prefix == 0)
    check("rejected: every row breaks a rule (Quantity <= 0 or UnitPrice <= 0)",
          r.rows == rejected.filter((F.col("Quantity") <= 0) | (F.col("UnitPrice") <= 0)).count())
    for name in tables:
        st = stats[name]
        check(f"{name}: LineTotal = Quantity x UnitPrice", st.bad_line_total == 0, f"{st.bad_line_total} wrong")
        check(f"{name}: no null Description", st.null_desc == 0)
        check(f"{name}: text is trimmed", st.untrimmed == 0)

    # Duplicates
    for name, table in tables.items():
        check(f"{name}: no duplicate rows", stats[name].rows == table.distinct().count())

    # Line key must identify exactly one row
    for name, table in tables.items():
        keys = table.select("InvoiceNo", "StockCode", "LineNo").distinct().count()
        check(f"{name}: (InvoiceNo, StockCode, LineNo) is unique", stats[name].rows == keys)

    # Reconciliation with Bronze
    silver_total = s.rows + c.rows + r.rows
    bronze_unique = bronze.dropDuplicates().count()
    check("row counts reconcile: Silver total = Bronze unique rows", silver_total == bronze_unique,
          f"silver={silver_total}, bronze_unique={bronze_unique}")

    print(f"\nsales={s.rows}  cancellations={c.rows}  rejected={r.rows}")
    return failures


def main():
    start = time.time()
    spark = get_spark("CheckSilver")
    failures = run_checks(
        spark.read.format("delta").load("data/silver/sales"),
        spark.read.format("delta").load("data/silver/cancellations"),
        spark.read.format("delta").load("data/silver/rejected"),
        read_bronze_initial(spark),
    )
    print(f"{len(failures)} check(s) failed in {time.time() - start:.0f}s")
    spark.stop()
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
