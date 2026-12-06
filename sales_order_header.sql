-- SILVER sales_order_header: dedup (ROW_NUMBER), type casting, status routing, channel, quarantine reason.
-- Contract: every silver query returns the business columns + quarantine_reason (NULL = good row).
WITH ranked AS (
    SELECT b.*,
           ROW_NUMBER() OVER (PARTITION BY b.SalesOrderID
                              ORDER BY TRY_CAST(b.ModifiedDate AS TIMESTAMP) DESC, b._ingested_at DESC) AS rn
    FROM bronze.salesorderheader AS b
),
typed AS (
    SELECT
        TRY_CAST(SalesOrderID AS INT)              AS SalesOrderID,
        TRIM(SalesOrderNumber)                     AS SalesOrderNumber,
        TRY_CAST(OrderDate AS TIMESTAMP)           AS OrderDateTime,
        TRY_CAST(DueDate AS TIMESTAMP)             AS DueDateTime,
        TRY_CAST(ShipDate AS TIMESTAMP)            AS ShipDateTime,
        TRY_CAST(Status AS INT)                    AS StatusCode,
        TRY_CAST(OnlineOrderFlag AS INT)           AS OnlineOrderFlag,
        TRY_CAST(CustomerID AS INT)                AS CustomerID,
        TRY_CAST(SalesPersonID AS INT)             AS SalesPersonID,
        TRY_CAST(TerritoryID AS INT)               AS TerritoryID,
        TRY_CAST(SubTotal AS DECIMAL(19, 4))       AS SubTotal,
        TRY_CAST(TaxAmt AS DECIMAL(19, 4))         AS TaxAmt,
        TRY_CAST(Freight AS DECIMAL(19, 4))        AS Freight,
        TRY_CAST(TotalDue AS DECIMAL(19, 4))       AS TotalDue,
        TRY_CAST(ModifiedDate AS TIMESTAMP)        AS ModifiedDate,
        _batch_id
    FROM ranked
    WHERE rn = 1
)
SELECT
    t.*,
    CASE t.StatusCode WHEN 1 THEN 'In process' WHEN 2 THEN 'Approved' WHEN 3 THEN 'Backordered'
                      WHEN 4 THEN 'Rejected' WHEN 5 THEN 'Shipped' WHEN 6 THEN 'Cancelled'
                      ELSE 'Unknown' END                                   AS StatusName,
    CASE WHEN t.StatusCode IN (1, 2, 3) THEN 'Open'
         WHEN t.StatusCode = 5 THEN 'Fulfilled'
         WHEN t.StatusCode IN (4, 6) THEN 'Exception'
         ELSE 'Unmapped' END                                               AS StatusRoute,
    CASE WHEN t.OnlineOrderFlag = 1 THEN 'Online' ELSE 'Reseller' END      AS Channel,
    CASE WHEN t.SalesOrderID IS NULL THEN 'missing SalesOrderID'
         WHEN t.OrderDateTime IS NULL THEN 'missing OrderDate'
         WHEN t.CustomerID IS NULL THEN 'missing CustomerID'
         WHEN t.ShipDateTime < t.OrderDateTime THEN 'ShipDate before OrderDate'
         WHEN t.SubTotal < 0 THEN 'negative SubTotal'
    END                                                                    AS quarantine_reason
FROM typed AS t
