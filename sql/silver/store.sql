-- SILVER store
WITH ranked AS (
    SELECT b.*,
           ROW_NUMBER() OVER (PARTITION BY b.BusinessEntityID
                              ORDER BY TRY_CAST(b.ModifiedDate AS TIMESTAMP) DESC, b._ingested_at DESC) AS rn
    FROM bronze.store AS b
)
SELECT
    TRY_CAST(BusinessEntityID AS INT) AS BusinessEntityID,
    TRIM(Name)                        AS StoreName,
    TRY_CAST(SalesPersonID AS INT)    AS SalesPersonID,
    TRY_CAST(ModifiedDate AS TIMESTAMP) AS ModifiedDate,
    CASE WHEN BusinessEntityID IS NULL THEN 'missing BusinessEntityID' END AS quarantine_reason
FROM ranked
WHERE rn = 1
