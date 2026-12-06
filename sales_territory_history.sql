-- SILVER sales_territory_history: source of the SCD2. A period that ends before it starts is quarantined.
WITH ranked AS (
    SELECT b.*,
           ROW_NUMBER() OVER (PARTITION BY b.BusinessEntityID, b.StartDate
                              ORDER BY TRY_CAST(b.ModifiedDate AS TIMESTAMP) DESC, b._ingested_at DESC) AS rn
    FROM bronze.salesterritoryhistory AS b
),
typed AS (
    SELECT
        TRY_CAST(BusinessEntityID AS INT) AS BusinessEntityID,
        TRY_CAST(TerritoryID AS INT)      AS TerritoryID,
        TRY_CAST(StartDate AS TIMESTAMP)  AS StartDate,
        TRY_CAST(EndDate AS TIMESTAMP)    AS EndDate,
        TRY_CAST(ModifiedDate AS TIMESTAMP) AS ModifiedDate
    FROM ranked
    WHERE rn = 1
)
SELECT t.*,
       CASE WHEN t.BusinessEntityID IS NULL OR t.StartDate IS NULL THEN 'missing key'
            WHEN t.EndDate < t.StartDate THEN 'EndDate before StartDate'
       END AS quarantine_reason
FROM typed AS t
