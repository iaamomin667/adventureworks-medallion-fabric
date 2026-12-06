-- GOLD dim_territory: TerritoryKey = TerritoryID; -1 = unknown member. RLS in Power BI filters TerritoryGroup.
SELECT t.TerritoryID AS TerritoryKey, t.TerritoryName AS Territory, t.CountryRegionCode, t.TerritoryGroup
FROM silver.sales_territory AS t
UNION ALL
SELECT -1, 'Unknown', '--', 'Unknown'
