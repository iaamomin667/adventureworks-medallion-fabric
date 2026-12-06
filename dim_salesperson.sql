-- GOLD dim_salesperson: current view of each salesperson (key = BusinessEntityID); -1 = online order, no salesperson.
WITH hist AS (
    SELECT BusinessEntityID, COUNT(*) AS TerritoryAssignments
    FROM silver.sales_territory_history
    GROUP BY BusinessEntityID
)
SELECT
    sp.BusinessEntityID                           AS SalesPersonKey,
    CONCAT_WS(' ', p.FirstName, p.LastName)       AS SalesPerson,
    COALESCE(t.TerritoryName, 'No territory')     AS CurrentTerritory,
    COALESCE(t.TerritoryGroup, 'n/a')             AS CurrentTerritoryGroup,
    sp.SalesQuota,
    COALESCE(h.TerritoryAssignments, 0)           AS TerritoryAssignments
FROM silver.sales_person AS sp
JOIN silver.person AS p ON p.BusinessEntityID = sp.BusinessEntityID
LEFT JOIN silver.sales_territory AS t ON t.TerritoryID = sp.TerritoryID
LEFT JOIN hist AS h ON h.BusinessEntityID = sp.BusinessEntityID
UNION ALL
SELECT -1, 'No salesperson (online order)', 'n/a', 'n/a', CAST(NULL AS DECIMAL(19, 4)), 0
