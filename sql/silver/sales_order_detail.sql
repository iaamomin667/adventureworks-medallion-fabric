-- SILVER sales_order_detail: grain = one order line. Dedup on (SalesOrderID, SalesOrderDetailID).
WITH ranked AS (
    SELECT b.*,
           ROW_NUMBER() OVER (PARTITION BY b.SalesOrderID, b.SalesOrderDetailID
                              ORDER BY TRY_CAST(b.ModifiedDate AS TIMESTAMP) DESC, b._ingested_at DESC) AS rn
    FROM bronze.salesorderdetail AS b
),
typed AS (
    SELECT
        TRY_CAST(SalesOrderID AS INT)              AS SalesOrderID,
        TRY_CAST(SalesOrderDetailID AS INT)        AS SalesOrderDetailID,
        TRY_CAST(ProductID AS INT)                 AS ProductID,
        TRY_CAST(OrderQty AS INT)                  AS OrderQty,
        TRY_CAST(UnitPrice AS DECIMAL(19, 4))      AS UnitPrice,
        TRY_CAST(UnitPriceDiscount AS DECIMAL(19, 4)) AS UnitPriceDiscount,
        TRY_CAST(LineTotal AS DECIMAL(38, 6))      AS LineTotal,
        TRY_CAST(ModifiedDate AS TIMESTAMP)        AS ModifiedDate,
        _batch_id
    FROM ranked
    WHERE rn = 1
)
SELECT
    t.*,
    CASE WHEN t.SalesOrderID IS NULL OR t.SalesOrderDetailID IS NULL THEN 'missing key'
         WHEN t.ProductID IS NULL THEN 'missing ProductID'
         WHEN t.OrderQty IS NULL OR t.OrderQty <= 0 THEN 'non-positive OrderQty'
         WHEN t.UnitPrice IS NULL OR t.UnitPrice < 0 THEN 'negative UnitPrice'
         WHEN t.UnitPriceDiscount IS NULL OR t.UnitPriceDiscount < 0 OR t.UnitPriceDiscount > 1
              THEN 'UnitPriceDiscount outside 0..1'
    END AS quarantine_reason
FROM typed AS t
