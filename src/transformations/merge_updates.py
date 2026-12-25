from delta.tables import DeltaTable

KEY = ["InvoiceNo", "StockCode", "LineNo"]


def merge_sales(spark, target_path, updates):
    """Upsert update lines into a Silver sales Delta table and return the merge metrics."""
    # MERGE is only safe if every incoming key is unique
    duplicates = updates.count() - updates.select(*KEY).distinct().count()
    if duplicates:
        raise ValueError(f"updates contain {duplicates} duplicate keys; MERGE would be ambiguous")

    target = DeltaTable.forPath(spark, target_path)
    condition = " AND ".join(f"t.{k} = s.{k}" for k in KEY)
    (
        target.alias("t")
        .merge(updates.alias("s"), condition)
        .whenMatchedUpdate(
            condition="t.Quantity <> s.Quantity OR t.UnitPrice <> s.UnitPrice",  # skip unchanged rows
            set={"Quantity": "s.Quantity", "UnitPrice": "s.UnitPrice", "LineTotal": "s.LineTotal"},
        )
        .whenNotMatchedInsertAll()
        .execute()
    )
    return target.history(1).select("operationMetrics").first()[0]
