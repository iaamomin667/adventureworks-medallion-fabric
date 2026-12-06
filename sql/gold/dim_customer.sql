-- GOLD dim_customer: individual vs store, deduplicated with ROW_NUMBER over the natural key (store / person).
-- A store has several Customer rows (one per contact). The master record is the one with the most orders.
WITH order_activity AS (
    SELECT CustomerID, COUNT(*) AS OrderCount, MAX(OrderDateTime) AS LastOrderDate
    FROM silver.sales_order_header
    GROUP BY CustomerID
),
cust AS (
    SELECT
        c.CustomerID, c.AccountNumber, c.CustomerType, c.StoreID,
        s.StoreName,
        CONCAT_WS(' ', p.FirstName, p.MiddleName, p.LastName) AS PersonName,
        CASE WHEN c.StoreID IS NOT NULL THEN CONCAT('S', c.StoreID)
             WHEN c.PersonID IS NOT NULL THEN CONCAT('P', c.PersonID)
             ELSE CONCAT('C', c.CustomerID) END AS NaturalKey,
        COALESCE(a.OrderCount, 0) AS OrderCount,
        a.LastOrderDate
    FROM silver.customer AS c
    LEFT JOIN silver.person AS p ON p.BusinessEntityID = c.PersonID
    LEFT JOIN silver.store  AS s ON s.BusinessEntityID = c.StoreID
    LEFT JOIN order_activity AS a ON a.CustomerID = c.CustomerID
),
ranked AS (
    SELECT cust.*,
           ROW_NUMBER() OVER (PARTITION BY NaturalKey ORDER BY OrderCount DESC, LastOrderDate DESC, CustomerID) AS rn,
           COUNT(*)     OVER (PARTITION BY NaturalKey) AS RecordsForNaturalKey
    FROM cust
)
SELECT
    r.CustomerID AS CustomerKey,
    r.AccountNumber,
    r.CustomerType,
    COALESCE(CASE r.CustomerType WHEN 'Store' THEN r.StoreName WHEN 'Individual' THEN r.PersonName END,
             'Unknown customer') AS CustomerName,
    CONCAT(COALESCE(CASE r.CustomerType WHEN 'Store' THEN r.StoreName WHEN 'Individual' THEN r.PersonName END,
                    'Unknown customer'), ' (', r.CustomerID, ')') AS CustomerLabel,
    CASE WHEN r.StoreID IS NOT NULL THEN r.PersonName END AS StoreContactName,
    r.NaturalKey,
    r.RecordsForNaturalKey,
    CASE WHEN r.rn = 1 THEN 1 ELSE 0 END AS IsMasterRecord,
    r.OrderCount,
    CAST(r.LastOrderDate AS DATE) AS LastOrderDate
FROM ranked AS r
