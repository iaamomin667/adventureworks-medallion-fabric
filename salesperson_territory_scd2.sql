-- SILVER salesperson_territory_scd2: Type 2 slowly changing dimension built with LEAD over StartDate.
--   valid_from = StartDate (inclusive)           valid_to = next StartDate (exclusive) | EndDate + 1 day | 9999-12-31
--   is_current = no next version and no EndDate  version_desc = 1 -> latest version (fact fallback)
-- Salespeople with no history rows get one sentinel version from 1900-01-01 so their orders still resolve a key.
-- Reads SILVER tables (already deduped and validated), not bronze.
WITH hist AS (
    SELECT h.BusinessEntityID AS SalesPersonID,
           h.TerritoryID,
           h.StartDate        AS valid_from,
           LEAD(h.StartDate) OVER (PARTITION BY h.BusinessEntityID ORDER BY h.StartDate) AS next_start,
           h.EndDate          AS SourceEndDate,
           'SalesTerritoryHistory' AS RecordSource
    FROM silver.sales_territory_history AS h
    UNION ALL
    SELECT sp.BusinessEntityID, sp.TerritoryID,
           CAST('1900-01-01 00:00:00' AS TIMESTAMP),
           CAST(NULL AS TIMESTAMP), CAST(NULL AS TIMESTAMP),
           'SalesPerson (no history rows; 1900-01-01 = sentinel)'
    FROM silver.sales_person AS sp
    WHERE NOT EXISTS (SELECT 1 FROM silver.sales_territory_history AS h WHERE h.BusinessEntityID = sp.BusinessEntityID)
)
SELECT
    x.SalesPersonID,
    x.TerritoryID,
    x.valid_from,
    COALESCE(x.next_start, CAST(DATE_ADD(x.SourceEndDate, 1) AS TIMESTAMP), CAST('9999-12-31 00:00:00' AS TIMESTAMP)) AS valid_to,
    CASE WHEN x.next_start IS NULL AND x.SourceEndDate IS NULL THEN 1 ELSE 0 END AS is_current,
    ROW_NUMBER() OVER (PARTITION BY x.SalesPersonID ORDER BY x.valid_from)       AS version_no,
    ROW_NUMBER() OVER (PARTITION BY x.SalesPersonID ORDER BY x.valid_from DESC)  AS version_desc,
    x.SourceEndDate,
    x.RecordSource,
    CAST(NULL AS STRING) AS quarantine_reason
FROM hist AS x
