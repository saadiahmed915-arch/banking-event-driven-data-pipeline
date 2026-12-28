-- Gold layer reports on the silver banking transactions table

-- 1) Row count check: silver must hold 299,500 rows
SELECT COUNT(*) AS silver_rows
FROM banking_db.silver;

-- 2) City-wise transaction totals
SELECT branch_city_clean AS city,
       COUNT(*) AS total_transactions,
       ROUND(SUM(amount), 2) AS total_amount
FROM banking_db.silver
GROUP BY branch_city_clean
ORDER BY total_amount DESC;

-- 3) Channel-wise totals (UPI / NEFT / ATM / CARD)
SELECT channel,
       COUNT(*) AS total_transactions,
       ROUND(SUM(amount), 2) AS total_amount
FROM banking_db.silver
GROUP BY channel
ORDER BY total_transactions DESC;

-- 4) CREDIT vs DEBIT net amount
SELECT transaction_type,
       COUNT(*) AS total_transactions,
       ROUND(SUM(signed_amount), 2) AS net_amount
FROM banking_db.silver
GROUP BY transaction_type;