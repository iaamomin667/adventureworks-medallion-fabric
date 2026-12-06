-- GOLD fact_sales_order_line. GRAIN: one row per order line (SalesOrderID, SalesOrderDetailID).
-- Cost = the ProductCostHistory period valid on the order date.
--   Correct inclusive-end test:  OrderDate >= StartDate AND (EndDate IS NULL OR OrderDate < EndDate + 1 day)
--   (EndDate is the LAST day of the period; `OrderDate <= EndDate` would drop orders placed after midnight that day.)
-- Joining cost history on ProductID alone would repeat each line once per cost period (fan-out): see dq_results #12.
-- SalesPersonVersionKey = the SCD2 version valid on the order date (latest version if the order is later than the
-- last period; -1 for online orders).
SELECT
    d.SalesOrderID,
    d.SalesOrderDetailID,
    h.SalesOrderNumber,
    CAST(h.OrderDateTime AS DATE)                                              AS OrderDate,
    YEAR(h.OrderDateTime) * 10000 + MONTH(h.OrderDateTime) * 100 + DAY(h.OrderDateTime) AS OrderDateKey,
    h.CustomerID                                                               AS CustomerKey,
    d.ProductID                                                                AS ProductKey,
    COALESCE(h.SalesPersonID, -1)                                              AS SalesPersonKey,
    COALESCE(sp.SalesPersonVersionKey, spl.SalesPersonVersionKey, -1)          AS SalesPersonVersionKey,
    COALESCE(h.TerritoryID, -1)                                                AS TerritoryKey,
    h.Channel,
    h.StatusName                                                               AS OrderStatus,
    h.StatusRoute,
    d.OrderQty,
    d.UnitPrice,
    d.UnitPriceDiscount,
    CAST(d.LineTotal AS DECIMAL(19, 6))                                        AS LineRevenue,
    COALESCE(ch.StandardCost, p.StandardCost)                                  AS UnitCost,
    CAST(d.OrderQty * COALESCE(ch.StandardCost, p.StandardCost) AS DECIMAL(19, 6)) AS LineCost,
    CAST(d.LineTotal - d.OrderQty * COALESCE(ch.StandardCost, p.StandardCost) AS DECIMAL(19, 6)) AS LineMargin,
    CASE WHEN ch.ProductID IS NULL THEN 'Product table (no cost period)' ELSE 'ProductCostHistory' END AS CostSource
FROM silver.sales_order_detail AS d
JOIN silver.sales_order_header AS h ON h.SalesOrderID = d.SalesOrderID
JOIN silver.product AS p ON p.ProductID = d.ProductID
LEFT JOIN silver.product_cost_history AS ch
       ON ch.ProductID = d.ProductID
      AND h.OrderDateTime >= ch.StartDate
      AND (ch.EndDate IS NULL OR h.OrderDateTime < CAST(DATE_ADD(ch.EndDate, 1) AS TIMESTAMP))
LEFT JOIN gold.dim_salesperson_scd2 AS sp
       ON sp.SalesPersonID = h.SalesPersonID
      AND h.OrderDateTime >= sp.valid_from AND h.OrderDateTime < sp.valid_to
LEFT JOIN gold.dim_salesperson_scd2 AS spl
       ON spl.SalesPersonID = h.SalesPersonID AND spl.version_desc = 1
