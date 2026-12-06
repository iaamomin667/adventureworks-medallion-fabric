-- SILVER product_cost_history: cost periods. EndDate is the LAST day of a period (inclusive).
WITH ranked AS (
    SELECT b.*,
           ROW_NUMBER() OVER (PARTITION BY b.ProductID, b.StartDate
                              ORDER BY TRY_CAST(b.ModifiedDate AS TIMESTAMP) DESC, b._ingested_at DESC) AS rn
    FROM bronze.productcosthistory AS b
),
typed AS (
    SELECT
        TRY_CAST(ProductID AS INT)               AS ProductID,
        TRY_CAST(StartDate AS TIMESTAMP)         AS StartDate,
        TRY_CAST(EndDate AS TIMESTAMP)           AS EndDate,
        TRY_CAST(StandardCost AS DECIMAL(19, 4)) AS StandardCost,
        TRY_CAST(ModifiedDate AS TIMESTAMP)      AS ModifiedDate
    FROM ranked
    WHERE rn = 1
)
SELECT t.*,
       CASE WHEN t.ProductID IS NULL OR t.StartDate IS NULL THEN 'missing key'
            WHEN t.EndDate < t.StartDate THEN 'EndDate before StartDate'
            WHEN t.StandardCost < 0 THEN 'negative StandardCost'
       END AS quarantine_reason
FROM typed AS t
