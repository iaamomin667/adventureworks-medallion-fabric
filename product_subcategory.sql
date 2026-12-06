-- SILVER product_subcategory
WITH ranked AS (
    SELECT b.*,
           ROW_NUMBER() OVER (PARTITION BY b.ProductSubcategoryID
                              ORDER BY TRY_CAST(b.ModifiedDate AS TIMESTAMP) DESC, b._ingested_at DESC) AS rn
    FROM bronze.productsubcategory AS b
)
SELECT
    TRY_CAST(ProductSubcategoryID AS INT) AS ProductSubcategoryID,
    TRY_CAST(ProductCategoryID AS INT)    AS ProductCategoryID,
    TRIM(Name)                            AS SubcategoryName,
    TRY_CAST(ModifiedDate AS TIMESTAMP)   AS ModifiedDate,
    CASE WHEN ProductSubcategoryID IS NULL THEN 'missing key' END AS quarantine_reason
FROM ranked
WHERE rn = 1
