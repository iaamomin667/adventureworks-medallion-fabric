-- SILVER sales_territory (`Group` is a reserved word, so it is quoted)
WITH ranked AS (
    SELECT b.*,
           ROW_NUMBER() OVER (PARTITION BY b.TerritoryID
                              ORDER BY TRY_CAST(b.ModifiedDate AS TIMESTAMP) DESC, b._ingested_at DESC) AS rn
    FROM bronze.salesterritory AS b
)
SELECT
    TRY_CAST(TerritoryID AS INT) AS TerritoryID,
    TRIM(Name)                   AS TerritoryName,
    TRIM(CountryRegionCode)      AS CountryRegionCode,
    TRIM(`Group`)                AS TerritoryGroup,
    TRY_CAST(ModifiedDate AS TIMESTAMP) AS ModifiedDate,
    CASE WHEN TerritoryID IS NULL THEN 'missing TerritoryID' END AS quarantine_reason
FROM ranked
WHERE rn = 1
