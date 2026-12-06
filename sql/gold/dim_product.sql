-- GOLD dim_product: Category > Subcategory hierarchy plus the CURRENT cost (cost-history row with EndDate IS NULL).
WITH cur_cost AS (
    SELECT ProductID, StandardCost,
           ROW_NUMBER() OVER (PARTITION BY ProductID ORDER BY StartDate DESC) AS rn
    FROM silver.product_cost_history
    WHERE EndDate IS NULL
)
SELECT
    p.ProductID                                  AS ProductKey,
    p.ProductNumber,
    p.ProductName,
    COALESCE(c.CategoryName, 'Uncategorized')    AS Category,
    COALESCE(sc.SubcategoryName, 'Uncategorized') AS Subcategory,
    COALESCE(p.Color, 'n/a')                     AS Color,
    CASE WHEN p.SellEndDate IS NULL AND p.DiscontinuedDate IS NULL THEN 'Active' ELSE 'Withdrawn' END AS SellStatus,
    p.ListPrice                                  AS CurrentListPrice,
    cc.StandardCost                              AS CurrentStandardCost,
    CASE WHEN cc.ProductID IS NULL THEN 0 ELSE 1 END AS HasCurrentCostPeriod
FROM silver.product AS p
LEFT JOIN silver.product_subcategory AS sc ON sc.ProductSubcategoryID = p.ProductSubcategoryID
LEFT JOIN silver.product_category    AS c  ON c.ProductCategoryID = sc.ProductCategoryID
LEFT JOIN cur_cost AS cc ON cc.ProductID = p.ProductID AND cc.rn = 1
