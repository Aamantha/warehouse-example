SELECT 
    product_id,
    SUM(quantity) AS total_quantity_sold,
    SUM(sale_amount) AS total_sale_amount
FROM giga.transactions
WHERE EXTRACT(YEAR FROM sale_date) = 2024
    AND is_return = FALSE
GROUP BY product_id
ORDER BY total_sale_amount DESC
LIMIT 5;