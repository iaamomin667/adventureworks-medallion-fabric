-- SILVER customer: one row per CustomerID (latest version). Store/individual typing happens here, master-record rule in gold.
WITH ranked AS (
    SELECT b.*,
           ROW_NUMBER() OVER (PARTITION BY b.CustomerID
                              ORDER BY TRY_CAST(b.ModifiedDate AS TIMESTAMP) DESC, b._ingested_at DESC) AS rn
    FROM bronze.customer AS b
),
typed AS (
    SELECT
        TRY_CAST(CustomerID AS INT)   AS CustomerID,
        TRY_CAST(PersonID AS INT)     AS PersonID,
        TRY_CAST(StoreID AS INT)      AS StoreID,
        TRY_CAST(TerritoryID AS INT)  AS TerritoryID,
        TRIM(AccountNumber)           AS AccountNumber,
        TRY_CAST(ModifiedDate AS TIMESTAMP) AS ModifiedDate
    FROM ranked
    WHERE rn = 1
)
SELECT t.*,
       CASE WHEN t.StoreID IS NOT NULL THEN 'Store'
            WHEN t.PersonID IS NOT NULL THEN 'Individual'
            ELSE 'Unknown' END AS CustomerType,
       CASE WHEN t.CustomerID IS NULL THEN 'missing CustomerID' END AS quarantine_reason
FROM typed AS t
