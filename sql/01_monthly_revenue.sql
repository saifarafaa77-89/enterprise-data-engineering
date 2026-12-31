-- Spark SQL and Fabric SQL analytics endpoint (default schema).
SELECT YEAR(order_date) AS sales_year, MONTH(order_date) AS sales_month,
       SUM(order_count) AS orders, SUM(completed_orders) AS completed_orders,
       CAST(SUM(revenue_cents) / 100.0 AS DECIMAL(20,2)) AS revenue_usd
FROM gold_daily_sales
GROUP BY YEAR(order_date), MONTH(order_date)
ORDER BY sales_year, sales_month
