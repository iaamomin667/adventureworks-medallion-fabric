-- SILVER product_category
WITH ranked AS (
    SELECT b.*,
           ROW_NUMBER() OVER (PARTITION BY b.ProductCategoryID
                              ORDER BY TRY_CAST(b.ModifiedDate AS TIMESTAMP) DESC, b._ingested_at DESC) AS rn
    FROM bronze.productcategory AS b
)
SELECT
    TRY_CAST(ProductCategoryID AS INT) AS ProductCategoryID,
    TRIM(Name)                         AS CategoryName,
    TRY_CAST(ModifiedDate AS TIMESTAMP) AS ModifiedDate,
    CASE WHEN ProductCategoryID IS NULL THEN 'missing key' END AS quarantine_reason
FROM ranked
WHERE rn = 1
