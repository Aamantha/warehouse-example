WITH monthly_sales AS (
    SELECT 
        DATE_TRUNC(sale_date, MONTH) AS month,
        SUM(sale_amount) AS total_sale_amount
    FROM giga.transactions
    WHERE EXTRACT(YEAR FROM sale_date) = 2024
    GROUP BY month
)
SELECT 
    month,
    total_sale_amount,
    CASE 
        WHEN LAG(total_sale_amount) OVER (ORDER BY month) IS NULL THEN 0
        ELSE ROUND(((total_sale_amount - LAG(total_sale_amount) OVER (ORDER BY month)) / 
              LAG(total_sale_amount) OVER (ORDER BY month)) * 100, 2)
    END AS percentage_growth
FROM monthly_sales
ORDER BY month;