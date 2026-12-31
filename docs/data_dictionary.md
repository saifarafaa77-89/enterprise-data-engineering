# Data contract

Grain: one fictional order per unique order_id, one product per order. No customer names, email addresses, payment details, or real PII. The seed is fixed at 42. The dataset covers calendar 2025.

| Raw field | Silver type | Meaning |
|---|---|---|
| raw_row_id | bigint | Unique ingestion sequence |
| order_id | string | Business key |
| order_date | date | Order date (UTC date convention) |
| customer_id | string | Synthetic customer identifier |
| product_id | string | Synthetic product identifier |
| region | string | US sales region |
| quantity | bigint | Units, valid 1–1000 |
| unit_price_cents | bigint | USD cents, positive |
| discount_bps | bigint | Basis points, 0–10000 |
| status | string | completed, cancelled, refunded |

Silver adds gross_cents (quantity × price), net_order_cents (gross less discount, rounded half up to nearest cent), recognized_revenue_cents (net only when completed). This is a simplified analytical revenue convention, not GAAP accounting. Cancelled and refunded orders count toward order volume but contribute zero revenue. Refunds are assumed full; no refund timing, shipping or taxes are modeled.

Bronze: every source row preserved as strings (empty CSV values read as null).
Silver: validated, deterministic unique rows. Quarantine: original raw fields plus first failure reason or duplicate_order.
Gold daily: one row per date + region; order count, counts by status, revenue cents.
Gold product: one row per product; order count, completed units, revenue cents.
