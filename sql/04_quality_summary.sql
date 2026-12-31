SELECT reason, COUNT(*) AS rejected_rows
FROM silver_quarantine
GROUP BY reason
ORDER BY rejected_rows DESC, reason
