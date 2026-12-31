"""Integration verification against an independent Python CSV oracle."""
import argparse
import csv
import json
from collections import Counter, defaultdict
from pathlib import Path
from pyspark.sql import SparkSession

def verify(spark, root, source):
    root = Path(root)
    with open(source, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    n = len(rows)
    assert n >= 1000 and n % 100 == 0
    assert len({r["raw_row_id"] for r in rows}) == n
    seen, reasons = set(), Counter()
    daily, product = defaultdict(lambda: [0]*5), defaultdict(lambda: [0]*3)
    for r in rows:
        reason = None
        if not r["customer_id"]: reason = "invalid_customer"
        elif int(r["quantity"]) <= 0: reason = "invalid_quantity"
        elif int(r["unit_price_cents"]) <= 0: reason = "invalid_price"
        elif r["status"] not in {"completed","cancelled","refunded"}: reason = "invalid_status"
        elif r["order_id"] in seen: reason = "duplicate_order"
        if reason:
            reasons[reason] += 1
            continue
        seen.add(r["order_id"])
        status = r["status"]
        units = int(r["quantity"])
        cents = (units*int(r["unit_price_cents"])*(10000-int(r["discount_bps"]))+5000)//10000 if status=="completed" else 0
        d = daily[(r["order_date"],r["region"])]
        d[0] += 1; d[1] += status=="completed"; d[2] += status=="cancelled"; d[3] += status=="refunded"; d[4] += cents
        p = product[r["product_id"]]
        p[0] += 1; p[1] += units if status=="completed" else 0; p[2] += cents
    assert len(seen) == n*98//100
    assert sum(reasons.values()) == n*2//100
    tables = ["bronze_orders","silver_orders","silver_quarantine","gold_daily_sales","gold_product_sales"]
    for name in tables:
        spark.read.parquet(str(root/name)).createOrReplaceTempView(name)
    assert spark.table("bronze_orders").count() == n
    assert spark.table("silver_orders").count() == len(seen)
    assert spark.table("silver_orders").select("order_id").distinct().count() == len(seen)
    assert spark.table("silver_quarantine").count() == sum(reasons.values())
    actual_reasons = {r.reason:r["count"] for r in spark.table("silver_quarantine").groupBy("reason").count().collect()}
    assert actual_reasons == dict(reasons)
    actual_daily = {(str(r.order_date),r.region):list(r)[2:] for r in spark.table("gold_daily_sales").collect()}
    actual_product = {r.product_id:list(r)[1:] for r in spark.table("gold_product_sales").collect()}
    assert actual_daily == dict(daily)
    assert actual_product == dict(product)
    metrics = json.loads((root/"run_metrics.json").read_text())
    assert metrics["revenue_cents"] == sum(x[-1] for x in daily.values())
    assert metrics["input_rows"] == n
    out = Path("evidence")
    out.mkdir(exist_ok=True)
    summary = {"verified_raw_rows":n,"verified_silver_rows":len(seen),
        "verified_quarantine_rows":sum(reasons.values()), "verified_daily_groups":len(daily),
        "verified_product_groups":len(product),"verified_revenue_cents":metrics["revenue_cents"],
        "status":"PASS","sql_queries":{}}
    for sql in sorted(Path("sql").glob("*.sql")):
        results = spark.sql(sql.read_text().strip().rstrip(";")).collect()
        assert results, f"empty result: {sql.name}"
        summary["sql_queries"][sql.name] = len(results)
        with (out/(sql.stem+".csv")).open("w", newline="") as f:
            w = csv.writer(f); w.writerow(results[0].__fields__); w.writerows(results)
    (out/"verification.json").write_text(json.dumps(summary,indent=2)+"\n")
    print(json.dumps(summary,indent=2))

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--root",default="data/lakehouse")
    p.add_argument("--source",default="data/raw/orders.csv")
    a = p.parse_args()
    spark = SparkSession.builder.master("local[2]").appName("VerifyOrders").config("spark.ui.enabled","false").config("spark.sql.shuffle.partitions","8").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        verify(spark,a.root,a.source)
    finally:
        spark.stop()
