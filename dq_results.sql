-- GOLD dq_results: one row per check. severity 'Error' with failed_rows > 0 stops the pipeline (see quality.evaluate_dq).
SELECT 1 AS check_id, 'Orders without any line' AS check_name, 'Error' AS severity,
       CAST((SELECT COUNT(*) FROM gold.fact_order_header WHERE LineCount = 0) AS BIGINT) AS failed_rows
UNION ALL SELECT 2, 'Order lines without a header', 'Error',
       CAST((SELECT COUNT(*) FROM silver.sales_order_detail d
             WHERE NOT EXISTS (SELECT 1 FROM silver.sales_order_header h WHERE h.SalesOrderID = d.SalesOrderID)) AS BIGINT)
UNION ALL SELECT 3, 'Header SubTotal <> SUM(LineTotal) (tolerance 0.01)', 'Error',
       CAST((SELECT COUNT(*) FROM gold.fact_order_header WHERE ReconStatus = 'Mismatch') AS BIGINT)
UNION ALL SELECT 4, 'Orphan CustomerKey (fact -> dim_customer)', 'Error',
       CAST((SELECT COUNT(*) FROM gold.fact_sales_order_line f
             WHERE NOT EXISTS (SELECT 1 FROM gold.dim_customer d WHERE d.CustomerKey = f.CustomerKey)) AS BIGINT)
UNION ALL SELECT 5, 'Orphan ProductKey (fact -> dim_product)', 'Error',
       CAST((SELECT COUNT(*) FROM gold.fact_sales_order_line f
             WHERE NOT EXISTS (SELECT 1 FROM gold.dim_product d WHERE d.ProductKey = f.ProductKey)) AS BIGINT)
UNION ALL SELECT 6, 'Orphan TerritoryKey (fact -> dim_territory)', 'Error',
       CAST((SELECT COUNT(*) FROM gold.fact_sales_order_line f
             WHERE NOT EXISTS (SELECT 1 FROM gold.dim_territory d WHERE d.TerritoryKey = f.TerritoryKey)) AS BIGINT)
UNION ALL SELECT 7, 'Orphan SalesPersonKey (fact -> dim_salesperson)', 'Error',
       CAST((SELECT COUNT(*) FROM gold.fact_sales_order_line f
             WHERE NOT EXISTS (SELECT 1 FROM gold.dim_salesperson d WHERE d.SalesPersonKey = f.SalesPersonKey)) AS BIGINT)
UNION ALL SELECT 8, 'Orphan OrderDateKey (fact -> dim_date)', 'Error',
       CAST((SELECT COUNT(*) FROM gold.fact_sales_order_line f
             WHERE NOT EXISTS (SELECT 1 FROM gold.dim_date d WHERE d.DateKey = f.OrderDateKey)) AS BIGINT)
UNION ALL SELECT 9, 'Orphan SalesPersonVersionKey (fact -> dim_salesperson_scd2)', 'Error',
       CAST((SELECT COUNT(*) FROM gold.fact_sales_order_line f
             WHERE NOT EXISTS (SELECT 1 FROM gold.dim_salesperson_scd2 d WHERE d.SalesPersonVersionKey = f.SalesPersonVersionKey)) AS BIGINT)
UNION ALL SELECT 10, 'Fact grain: duplicate order lines', 'Error',
       CAST((SELECT COUNT(*) - COUNT(DISTINCT CONCAT(SalesOrderID, '-', SalesOrderDetailID)) FROM gold.fact_sales_order_line) AS BIGINT)
UNION ALL SELECT 11, 'Fact rows minus silver detail rows (must be 0)', 'Error',
       CAST((SELECT COUNT(*) FROM gold.fact_sales_order_line) - (SELECT COUNT(*) FROM silver.sales_order_detail) AS BIGINT)
UNION ALL SELECT 12, 'BAD-JOIN DEMO: extra rows if cost history were joined on ProductID only', 'Info',
       CAST((SELECT COUNT(*) FROM silver.sales_order_detail d
             JOIN silver.product_cost_history h ON h.ProductID = d.ProductID)
          - (SELECT COUNT(*) FROM silver.sales_order_detail) AS BIGINT)
UNION ALL SELECT 13, 'Order lines with no cost period (fallback to Product.StandardCost)', 'Warning',
       CAST((SELECT COUNT(*) FROM gold.fact_sales_order_line WHERE CostSource <> 'ProductCostHistory') AS BIGINT)
UNION ALL SELECT 14, 'Quarantined order headers', 'Warning',
       CAST((SELECT COUNT(*) FROM silver_quarantine.sales_order_header) AS BIGINT)
UNION ALL SELECT 15, 'Quarantined order lines', 'Warning',
       CAST((SELECT COUNT(*) FROM silver_quarantine.sales_order_detail) AS BIGINT)
UNION ALL SELECT 16, 'Row conservation: bronze order headers vs silver + quarantine', 'Error',
       CAST((SELECT COUNT(DISTINCT SalesOrderID) FROM bronze.salesorderheader)
          - (SELECT COUNT(*) FROM silver.sales_order_header)
          - (SELECT COUNT(*) FROM silver_quarantine.sales_order_header) AS BIGINT)
UNION ALL SELECT 17, 'Row conservation: bronze order lines vs silver + quarantine', 'Error',
       CAST((SELECT COUNT(*) FROM (SELECT DISTINCT SalesOrderID, SalesOrderDetailID FROM bronze.salesorderdetail) x)
          - (SELECT COUNT(*) FROM silver.sales_order_detail)
          - (SELECT COUNT(*) FROM silver_quarantine.sales_order_detail) AS BIGINT)
