-- Students can wire this into the execution engine.
CREATE OR REPLACE TABLE analytics_sales_orders AS
SELECT *
FROM raw_sales_orders
WHERE status = 'completed';
