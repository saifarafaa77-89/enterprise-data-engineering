SELECT region, SUM(order_count) AS orders,
       CAST(100.0 * SUM(cancelled_orders) / NULLIF(SUM(order_count),0) AS DECIMAL(10,2)) AS cancellation_pct,
       CAST(100.0 * SUM(refunded_orders) / NULLIF(SUM(order_count),0) AS DECIMAL(10,2)) AS refund_pct,
       CAST(SUM(revenue_cents) / 100.0 AS DECIMAL(20,2)) AS revenue_usd
FROM gold_daily_sales
GROUP BY region
ORDER BY revenue_usd DESC
