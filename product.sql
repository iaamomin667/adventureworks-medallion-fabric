-- SILVER product
WITH ranked AS (
    SELECT b.*,
           ROW_NUMBER() OVER (PARTITION BY b.ProductID
                              ORDER BY TRY_CAST(b.ModifiedDate AS TIMESTAMP) DESC, b._ingested_at DESC) AS rn
    FROM bronze.product AS b
),
typed AS (
    SELECT
        TRY_CAST(ProductID AS INT)             AS ProductID,
        TRIM(ProductNumber)                    AS ProductNumber,
        TRIM(Name)                             AS ProductName,
        TRIM(Color)                            AS Color,
        TRY_CAST(StandardCost AS DECIMAL(19, 4)) AS StandardCost,
        TRY_CAST(ListPrice AS DECIMAL(19, 4))  AS ListPrice,
        TRY_CAST(ProductSubcategoryID AS INT)  AS ProductSubcategoryID,
        TRY_CAST(SellStartDate AS TIMESTAMP)   AS SellStartDate,
        TRY_CAST(SellEndDate AS TIMESTAMP)     AS SellEndDate,
        TRY_CAST(DiscontinuedDate AS TIMESTAMP) AS DiscontinuedDate,
        TRY_CAST(ModifiedDate AS TIMESTAMP)    AS ModifiedDate
    FROM ranked
    WHERE rn = 1
)
SELECT t.*,
       CASE WHEN t.ProductID IS NULL THEN 'missing ProductID'
            WHEN t.StandardCost < 0 OR t.ListPrice < 0 THEN 'negative price or cost'
       END AS quarantine_reason
FROM typed AS t
