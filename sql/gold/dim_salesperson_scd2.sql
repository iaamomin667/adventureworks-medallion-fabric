-- GOLD dim_salesperson_scd2: one row per salesperson per territory assignment (the SCD2 "versions").
-- SalesPersonVersionKey = SalesPersonID * 100 + version_no (stable as long as history is only appended to).
SELECT
    s.SalesPersonID * 100 + s.version_no           AS SalesPersonVersionKey,
    s.SalesPersonID,
    CONCAT_WS(' ', p.FirstName, p.LastName)        AS SalesPerson,
    COALESCE(s.TerritoryID, -1)                    AS TerritoryKey,
    COALESCE(t.TerritoryName, 'No territory')      AS Territory,
    t.TerritoryGroup,
    s.valid_from, s.valid_to, s.is_current, s.version_no, s.version_desc, s.RecordSource
FROM silver.salesperson_territory_scd2 AS s
JOIN silver.person AS p ON p.BusinessEntityID = s.SalesPersonID
LEFT JOIN silver.sales_territory AS t ON t.TerritoryID = s.TerritoryID
UNION ALL
SELECT -1, CAST(NULL AS INT), 'No salesperson (online order)', -1, 'Unknown', 'Unknown',
       CAST('1900-01-01 00:00:00' AS TIMESTAMP), CAST('9999-12-31 00:00:00' AS TIMESTAMP), 1, 1, 1, 'Unknown member'
