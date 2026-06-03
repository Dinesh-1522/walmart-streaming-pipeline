-- Replace the path with your local absolute project path if needed.
-- In Spark SQL, Delta path tables can be queried with: delta.`/path/to/table`

-- 1. Top products by revenue across all stores.
SELECT
  product_id,
  product_name,
  category,
  SUM(units_sold) AS units_sold,
  ROUND(SUM(revenue), 2) AS revenue
FROM delta.`data/delta/sales_metrics`
GROUP BY product_id, product_name, category
ORDER BY revenue DESC;

-- 2. What is selling hot right now in Dallas?
SELECT
  product_name,
  category,
  SUM(units_sold) AS units_sold,
  ROUND(SUM(revenue), 2) AS revenue
FROM delta.`data/delta/sales_metrics`
WHERE store_city = 'Dallas'
GROUP BY product_name, category
ORDER BY units_sold DESC;

-- 3. Revenue by city.
SELECT
  store_city,
  store_state,
  ROUND(SUM(revenue), 2) AS revenue,
  SUM(transaction_count) AS transactions
FROM delta.`data/delta/sales_metrics`
GROUP BY store_city, store_state
ORDER BY revenue DESC;

-- 4. Recent one-minute product windows.
SELECT
  window_start,
  window_end,
  store_id,
  product_name,
  units_sold,
  revenue
FROM delta.`data/delta/sales_metrics`
ORDER BY window_start DESC, revenue DESC;
