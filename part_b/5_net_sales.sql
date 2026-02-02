SELECT 
    cp.customer_id,
    cp.country,
    SUM(CASE 
        WHEN t.is_return = TRUE THEN -t.sale_amount 
        ELSE t.sale_amount 
    END) AS clv_amount
FROM giga.customer_profiles cp
INNER JOIN giga.transactions t 
    ON cp.customer_id = t.customer_id
GROUP BY cp.customer_id, cp.country
ORDER BY clv_amount DESC;