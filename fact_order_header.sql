-- GOLD fact_order_header: one row per order, with header SubTotal vs SUM(LineTotal) reconciliation.
WITH lines AS (
    SELECT SalesOrderID, COUNT(*) AS LineCount, SUM(LineTotal) AS LineSum
    FROM silver.sales_order_detail
    GROUP BY SalesOrderID
)
SELECT
    h.SalesOrderID,
    h.SalesOrderNumber,
    CAST(h.OrderDateTime AS DATE)           AS OrderDate,
    h.CustomerID                            AS CustomerKey,
    COALESCE(h.SalesPersonID, -1)           AS SalesPersonKey,
    COALESCE(h.TerritoryID, -1)             AS TerritoryKey,
    h.Channel,
    h.StatusName                            AS OrderStatus,
    h.SubTotal                              AS HeaderSubTotal,
    h.TaxAmt, h.Freight, h.TotalDue,
    COALESCE(l.LineCount, 0)                AS LineCount,
    CAST(COALESCE(l.LineSum, 0) AS DECIMAL(19, 6)) AS LineSum,
    CAST(h.SubTotal - COALESCE(l.LineSum, 0) AS DECIMAL(19, 6)) AS ReconDifference,
    CASE WHEN l.SalesOrderID IS NULL THEN 'No lines'
         WHEN ABS(h.SubTotal - l.LineSum) >= 0.01 THEN 'Mismatch'
         ELSE 'Match' END                   AS ReconStatus
FROM silver.sales_order_header AS h
LEFT JOIN lines AS l ON l.SalesOrderID = h.SalesOrderID
