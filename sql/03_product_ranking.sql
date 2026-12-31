SELECT product_id, completed_units,
       CAST(revenue_cents / 100.0 AS DECIMAL(20,2)) AS revenue_usd,
       DENSE_RANK() OVER (ORDER BY revenue_cents DESC) AS revenue_rank
FROM gold_product_sales
ORDER BY revenue_rank, product_id
