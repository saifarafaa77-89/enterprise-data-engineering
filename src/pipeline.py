"""Full-refresh batch pipeline. Run locally or load this module in Fabric."""
import argparse
import json
from pathlib import Path
from pyspark.sql import SparkSession, Window, functions as F, types as T

RAW_FIELDS = ["raw_row_id", "order_id", "order_date", "customer_id", "product_id",
              "region", "quantity", "unit_price_cents", "discount_bps", "status"]
RAW_SCHEMA = T.StructType([T.StructField(n, T.StringType(), True) for n in RAW_FIELDS])

def checked(condition, message):
    if not condition:
        raise ValueError("Quality gate failed: " + message)

def classify(bronze):
    d = bronze
    for c in ["raw_row_id", "quantity", "unit_price_cents", "discount_bps"]:
        d = d.withColumn(c + "_typed", F.expr(f"try_cast({c} as BIGINT)"))
    d = d.withColumn("order_date_typed", F.expr("try_cast(order_date as DATE)"))
    d = d.withColumn("invalid_reason",
        F.when(F.col("raw_row_id_typed").isNull() | (F.col("raw_row_id_typed") <= 0), "invalid_raw_id")
         .when(F.col("order_id").isNull() | ~F.col("order_id").rlike("^O[0-9]{8}$"), "invalid_order_id")
         .when(F.col("order_date_typed").isNull(), "invalid_date")
         .when(F.col("customer_id").isNull() | ~F.col("customer_id").rlike("^C[0-9]{5}$"), "invalid_customer")
         .when(F.col("product_id").isNull() | ~F.col("product_id").rlike("^P[0-9]{4}$"), "invalid_product")
         .when(F.col("region").isNull() | ~F.col("region").isin("Northeast","Southeast","Midwest","West"), "invalid_region")
         .when(F.col("quantity_typed").isNull() | ~F.col("quantity_typed").between(1,1000), "invalid_quantity")
         .when(F.col("unit_price_cents_typed").isNull() | ~F.col("unit_price_cents_typed").between(1,10_000_000), "invalid_price")
         .when(F.col("discount_bps_typed").isNull() | ~F.col("discount_bps_typed").between(0,10000), "invalid_discount")
         .when(F.col("status").isNull() | ~F.col("status").isin("completed","cancelled","refunded"), "invalid_status"))
    invalid = d.filter("invalid_reason IS NOT NULL").select(*RAW_FIELDS, F.col("invalid_reason").alias("reason"))
    valid = d.filter("invalid_reason IS NULL")
    # Stable duplicate policy: first valid source row wins.
    rank = Window.partitionBy("order_id").orderBy("raw_row_id_typed")
    ranked = valid.withColumn("duplicate_rank", F.row_number().over(rank))
    duplicates = ranked.filter("duplicate_rank > 1").select(*RAW_FIELDS, F.lit("duplicate_order").alias("reason"))
    silver = ranked.filter("duplicate_rank = 1").select(
        F.col("raw_row_id_typed").alias("raw_row_id"), "order_id",
        F.col("order_date_typed").alias("order_date"), "customer_id", "product_id", "region",
        *[F.col(c+"_typed").alias(c) for c in ["quantity","unit_price_cents","discount_bps"]],
        "status")
    silver = silver.withColumn("gross_cents", F.col("quantity")*F.col("unit_price_cents"))
    # Integer-based half-up rounding; bounded inputs avoid overflow.
    silver = silver.withColumn("net_order_cents", F.expr(
        "(gross_cents * (10000 - discount_bps) + 5000) DIV 10000"))
    silver = silver.withColumn("recognized_revenue_cents",
        F.when(F.col("status") == "completed", F.col("net_order_cents")).otherwise(F.lit(0)))
    return silver, invalid.unionByName(duplicates)

DAILY_SQL = """
SELECT order_date, region, COUNT(*) AS order_count,
       SUM(CASE WHEN status='completed' THEN 1 ELSE 0 END) AS completed_orders,
       SUM(CASE WHEN status='cancelled' THEN 1 ELSE 0 END) AS cancelled_orders,
       SUM(CASE WHEN status='refunded' THEN 1 ELSE 0 END) AS refunded_orders,
       SUM(recognized_revenue_cents) AS revenue_cents
FROM silver_orders GROUP BY order_date, region
"""
PRODUCT_SQL = """
SELECT product_id, COUNT(*) AS order_count,
       SUM(CASE WHEN status='completed' THEN quantity ELSE 0 END) AS completed_units,
       SUM(recognized_revenue_cents) AS revenue_cents
FROM silver_orders GROUP BY product_id
"""

def run(spark, source, output, mode="local", expected_rows=None):
    """Read raw CSV; validate before publishing Gold; return run metrics."""
    if mode not in {"local", "fabric"}:
        raise ValueError("mode must be local or fabric")
    bronze = spark.read.option("header",True).option("mode","FAILFAST").schema(RAW_SCHEMA).csv(source).cache()
    silver, quarantine = classify(bronze)
    silver, quarantine = silver.cache(), quarantine.cache()
    try:
        raw = bronze.count()
        checked(raw > 0, "nonempty input")
        if expected_rows is not None:
            checked(raw == expected_rows, "expected source volume")
        checked(bronze.select("raw_row_id").distinct().count() == raw and
                bronze.filter("raw_row_id IS NULL").count() == 0, "unique non-null raw row IDs")
        clean, rejected = silver.count(), quarantine.count()
        checked(raw == clean + rejected, "row-count reconciliation")
        checked(clean > 0, "nonempty Silver")
        checked(silver.select("order_id").distinct().count() == clean, "Silver unique business key")
        checked(silver.filter("recognized_revenue_cents < 0 OR recognized_revenue_cents IS NULL").count() == 0,
                "nonnegative non-null revenue")
        silver.createOrReplaceTempView("silver_orders")
        daily, product = spark.sql(DAILY_SQL).cache(), spark.sql(PRODUCT_SQL).cache()
        totals = silver.agg(F.sum("recognized_revenue_cents"), F.count("*")).first()
        checked(all(g.agg(F.sum("revenue_cents"), F.sum("order_count")).first() == totals
                    for g in (daily, product)), "Gold revenue and order reconciliation")
        reasons = {r.reason:r["count"] for r in quarantine.groupBy("reason").count().collect()}
        metrics = {"input_rows":raw, "silver_rows":clean, "quarantine_rows":rejected,
                   "rejection_reasons":reasons, "gold_daily_rows":daily.count(),
                   "gold_product_rows":product.count(), "revenue_cents":totals[0],
                   "quality_gates":"PASS", "mode":mode}
        # Full replacement is idempotent for the same input; not atomic across tables.
        for name, frame in [("bronze_orders",bronze), ("silver_orders",silver),
                            ("silver_quarantine",quarantine), ("gold_daily_sales",daily),
                            ("gold_product_sales",product)]:
            if mode == "local":
                frame.write.mode("overwrite").parquet(str(Path(output)/name))
            else:
                frame.write.format("delta").mode("overwrite").option("overwriteSchema","true").saveAsTable(name)
        if mode == "local":
            Path(output).mkdir(parents=True,exist_ok=True)
            (Path(output)/"run_metrics.json").write_text(json.dumps(metrics,indent=2)+"\n")
        return metrics
    finally:
        for frame in [bronze,silver,quarantine]:
            frame.unpersist()
        for name in ["daily", "product"]:
            if name in locals():
                locals()[name].unpersist()

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--source", default="data/raw/orders.csv")
    p.add_argument("--output", default="data/lakehouse")
    p.add_argument("--expected-rows", type=int, default=100_000)
    a = p.parse_args()
    spark = SparkSession.builder.master("local[2]").appName("EnterpriseOrders") \
        .config("spark.sql.shuffle.partitions","8").config("spark.ui.enabled","false") \
        .config("spark.sql.session.timeZone","UTC").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        print(json.dumps(run(spark,a.source,a.output,expected_rows=a.expected_rows),indent=2))
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
