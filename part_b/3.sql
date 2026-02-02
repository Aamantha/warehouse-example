SELECT COUNT(DISTINCT cp.customer_id) AS total_customers
FROM giga.customer_profiles cp
INNER JOIN giga.transactions t 
    ON cp.customer_id = t.customer_id
WHERE cp.is_active = TRUE
    AND cp.loyalty_tier = 'Gold'
    AND t.is_return = FALSE
    AND t.sale_amount > 100;