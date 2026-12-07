# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# CELL ********************

# NB_Gold — paste-ready Fabric notebook
# Paste one CELL block at a time into a new Fabric notebook (PySpark).
# Or paste the whole file and split at the '# %%' lines.
# In Fabric, mark the parameters cell: cell '...' menu -> Toggle parameter cell.
# Attach the lakehouses listed in the first markdown cell before you run.

# %%  CELL 1 (md)
# # NB_Gold
#
# Star schema in `LH_Gold` for a Direct Lake semantic model, plus `dq_results` (17 checks).
#
# Dimensions: `dim_territory`, `dim_salesperson`, `dim_salesperson_scd2`, `dim_customer`, `dim_product`, `dim_date`.
# Facts: `fact_sales_order_line` (grain = order line), `fact_order_header` (grain = order, with header-vs-line reconciliation).
#
# `dim_date` is built in Python (a calendar is not a SQL job) covering whole years of order dates.
# The other tables use the **same Spark SQL** as the Databricks package (`sql/gold/*.sql`).
#
# Error-severity failures in `dq_results` raise at the end so the pipeline stops and the semantic model keeps yesterday's data.
# `NB_DQ_Checks` reprints the headline numbers (expect **121,317** lines, **31,465** orders, revenue **≈ 109,846,381.40** on the AdventureWorks2025 copy this was built against).
#
# **Attach lakehouses:** default = `LH_Gold`, also add `LH_Silver` and `LH_Bronze` (the conservation checks read bronze and quarantine).

# %%  CELL 2 (parameters)
# This is the parameters cell.
# In Fabric: click the "..." menu on this cell -> Toggle parameter cell.
# A pipeline Notebook activity can override any of these with baseParameters of the same name.
# There are no secrets here. The Copy activity (not these notebooks) talks to SQL Server.

workspace_name = "AW-Medallion-Fabric"   # used only if you switch use_three_part_names on
lh_bronze = "LH_Bronze"
lh_silver = "LH_Silver"
lh_gold = "LH_Gold"
# If SHOW TABLES lists a schema (usually dbo) and two-part names fail, set these to "dbo".
bronze_schema = "dbo"
silver_schema = "dbo"
gold_schema = "dbo"
use_three_part_names = "true"        # "true" -> `AW-Medallion-Dev`.`LH_Bronze`.`sales_customer`
batch_id = ""                         # empty = generate one
source_system = "AdventureWorks2025"

# %%  CELL 3 (code)
BRONZE_TABLES = [
  {
    "spark_name": "salesorderheader",
    "fabric_name": "sales_salesorderheader",
    "schema": "Sales",
    "table": "SalesOrderHeader",
    "pk": [
      "SalesOrderID"
    ],
    "watermark": "ModifiedDate"
  },
  {
    "spark_name": "salesorderdetail",
    "fabric_name": "sales_salesorderdetail",
    "schema": "Sales",
    "table": "SalesOrderDetail",
    "pk": [
      "SalesOrderID",
      "SalesOrderDetailID"
    ],
    "watermark": "ModifiedDate"
  },
  {
    "spark_name": "customer",
    "fabric_name": "sales_customer",
    "schema": "Sales",
    "table": "Customer",
    "pk": [
      "CustomerID"
    ],
    "watermark": "ModifiedDate"
  },
  {
    "spark_name": "person",
    "fabric_name": "person_person",
    "schema": "Person",
    "table": "Person",
    "pk": [
      "BusinessEntityID"
    ],
    "watermark": "ModifiedDate"
  },
  {
    "spark_name": "store",
    "fabric_name": "sales_store",
    "schema": "Sales",
    "table": "Store",
    "pk": [
      "BusinessEntityID"
    ],
    "watermark": "ModifiedDate"
  },
  {
    "spark_name": "product",
    "fabric_name": "production_product",
    "schema": "Production",
    "table": "Product",
    "pk": [
      "ProductID"
    ],
    "watermark": "ModifiedDate"
  },
  {
    "spark_name": "productsubcategory",
    "fabric_name": "production_productsubcategory",
    "schema": "Production",
    "table": "ProductSubcategory",
    "pk": [
      "ProductSubcategoryID"
    ],
    "watermark": "ModifiedDate"
  },
  {
    "spark_name": "productcategory",
    "fabric_name": "production_productcategory",
    "schema": "Production",
    "table": "ProductCategory",
    "pk": [
      "ProductCategoryID"
    ],
    "watermark": "ModifiedDate"
  },
  {
    "spark_name": "salesterritory",
    "fabric_name": "sales_salesterritory",
    "schema": "Sales",
    "table": "SalesTerritory",
    "pk": [
      "TerritoryID"
    ],
    "watermark": "ModifiedDate"
  },
  {
    "spark_name": "salesperson",
    "fabric_name": "sales_salesperson",
    "schema": "Sales",
    "table": "SalesPerson",
    "pk": [
      "BusinessEntityID"
    ],
    "watermark": "ModifiedDate"
  },
  {
    "spark_name": "salesterritoryhistory",
    "fabric_name": "sales_salesterritoryhistory",
    "schema": "Sales",
    "table": "SalesTerritoryHistory",
    "pk": [
      "BusinessEntityID",
      "StartDate"
    ],
    "watermark": "ModifiedDate"
  },
  {
    "spark_name": "productcosthistory",
    "fabric_name": "production_productcosthistory",
    "schema": "Production",
    "table": "ProductCostHistory",
    "pk": [
      "ProductID",
      "StartDate"
    ],
    "watermark": "ModifiedDate"
  }
]
SILVER_ENTITIES = [
  "sales_order_header",
  "sales_order_detail",
  "customer",
  "person",
  "store",
  "product",
  "product_subcategory",
  "product_category",
  "sales_territory",
  "sales_person",
  "sales_territory_history",
  "product_cost_history",
  "salesperson_territory_scd2"
]
GOLD_TABLES = [
    "dim_territory",
    "dim_salesperson",
    "dim_salesperson_scd2",
    "dim_customer",
    "dim_product",
    "dim_date",
    "fact_sales_order_line",
    "fact_order_header",
    "dq_results"
]
AUDIT_COLUMNS = ["_source_system", "_source_table", "_batch_id", "_ingested_at"]
SOURCE_SYSTEM = "AdventureWorks2025"
print('Expected bronze tables (Copy activity sink names):')
for r in BRONZE_TABLES:
    print(f"  {r['schema']}.{r['table']:<24} ->  {lh_bronze}.{r['fabric_name']}")

# %%  CELL 4 (code)
# Shared helpers (same text in every notebook). `spark` is already in the Fabric session.
import re
import uuid
from datetime import date, datetime, timedelta

try:
    from pyspark.sql import functions as F, Row  # noqa: F401
except ImportError:
    F = None
    Row = None


def _now():
    return datetime.utcnow()


def new_batch_id(run_id=None, now=None):
    now = now or _now()
    return f"{now:%Y%m%dT%H%M%SZ}-{(run_id or uuid.uuid4().hex)[:8]}"


def qname(lakehouse, table, schema=""):
    schema = (schema or "").strip()
    if str(use_three_part_names).lower() == "true" and workspace_name:
        parts = [workspace_name, lakehouse] + ([schema] if schema else []) + [table]
        return ".".join(f"`{p}`" for p in parts)
    return f"{lakehouse}.{schema}.{table}" if schema else f"{lakehouse}.{table}"


def bronze_name(fabric_name):
    return qname(lh_bronze, fabric_name, bronze_schema)


def silver_name(entity):
    return qname(lh_silver, entity, silver_schema)


def quarantine_name(entity):
    return qname(lh_silver, f"quarantine_{entity}", silver_schema)


def gold_name(table):
    return qname(lh_gold, table, gold_schema)


def qualify_sql(sql):
    """Rewrite bronze./silver./gold. names in the packaged Spark SQL to lakehouse tables."""
    pairs = []
    for entity in SILVER_ENTITIES:
        pairs.append((f"silver_quarantine.{entity}", quarantine_name(entity)))
    for entity in SILVER_ENTITIES:
        pairs.append((f"silver.{entity}", silver_name(entity)))
    for table in GOLD_TABLES:
        pairs.append((f"gold.{table}", gold_name(table)))
    for row in sorted(BRONZE_TABLES, key=lambda r: -len(r["spark_name"])):
        pairs.append((f"bronze.{row['spark_name']}", bronze_name(row["fabric_name"])))
    out = sql
    for old, new in pairs:
        out = re.sub(r"\b" + re.escape(old) + r"\b", new, out)
    return out


def load_table(name):
    return spark.read.table(name)  # noqa: F821


def table_exists(name):
    try:
        spark.read.table(name).limit(0)  # noqa: F821
        return True
    except Exception:
        return False


def save_delta(df, name, mode="overwrite"):
    (df.write.format("delta").mode(mode)
       .option("overwriteSchema", "true")
       .saveAsTable(name))


def exit_notebook(msg):
    print(msg)
    try:
        import notebookutils  # Fabric
        notebookutils.notebook.exit(msg)
    except Exception:
        pass


BATCH_ID = batch_id or new_batch_id()
print(f"batch_id={BATCH_ID}  bronze={lh_bronze}  silver={lh_silver}  gold={lh_gold}")

# %%  CELL 5 (code)
def evaluate_dq(results):
    """Error + failed_rows > 0 blocks the run. Warning is reported. Info is ignored."""
    errors, warnings = [], []
    for r in results:
        if r["failed_rows"] and r["failed_rows"] > 0:
            if r["severity"] == "Error":
                errors.append(r)
            elif r["severity"] == "Warning":
                warnings.append(r)
    return {"errors": errors, "warnings": warnings}


def format_report(results):
    lines = [f"{'id':>3}  {'severity':<8} {'failed':>10}  check"]
    for r in sorted(results, key=lambda x: x["check_id"]):
        lines.append(f"{r['check_id']:>3}  {r['severity']:<8} {r['failed_rows']:>10,}  {r['check_name']}")
    return "\n".join(lines)


class DataQualityError(RuntimeError):
    """Raised so the Fabric pipeline marks the notebook activity as failed."""

# %%  CELL 6 (code)
def date_key(d):
    return d.year * 10000 + d.month * 100 + d.day


def date_dim_bounds(min_order, max_order):
    """Whole calendar years that cover every order date."""
    return date(min_order.year, 1, 1), date(max_order.year, 12, 31)


def build_date_dim(start, end):
    if end < start:
        raise ValueError("end before start")
    rows, d = [], start
    names_m = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split()
    names_d = "Mon Tue Wed Thu Fri Sat Sun".split()
    while d <= end:
        rows.append({
            "DateKey": date_key(d),
            "Date": d,
            "Year": d.year,
            "Quarter": f"Q{(d.month - 1) // 3 + 1}",
            "MonthNumber": d.month,
            "MonthName": names_m[d.month - 1],
            "YearMonth": f"{d.year:04d}-{d.month:02d}",
            "MonthStart": d.replace(day=1),
            "DayOfWeekNumber": d.isoweekday(),
            "DayName": names_d[d.isoweekday() - 1],
            "IsWeekend": "Weekend" if d.isoweekday() >= 6 else "Weekday",
        })
        d += timedelta(days=1)
    return rows

# %%  CELL 7 (code)
GOLD_SQL = {
  "dim_territory": "-- GOLD dim_territory: TerritoryKey = TerritoryID; -1 = unknown member. RLS in Power BI filters TerritoryGroup.\nSELECT t.TerritoryID AS TerritoryKey, t.TerritoryName AS Territory, t.CountryRegionCode, t.TerritoryGroup\nFROM silver.sales_territory AS t\nUNION ALL\nSELECT -1, 'Unknown', '--', 'Unknown'\n",
  "dim_salesperson": "-- GOLD dim_salesperson: current view of each salesperson (key = BusinessEntityID); -1 = online order, no salesperson.\nWITH hist AS (\n    SELECT BusinessEntityID, COUNT(*) AS TerritoryAssignments\n    FROM silver.sales_territory_history\n    GROUP BY BusinessEntityID\n)\nSELECT\n    sp.BusinessEntityID                           AS SalesPersonKey,\n    CONCAT_WS(' ', p.FirstName, p.LastName)       AS SalesPerson,\n    COALESCE(t.TerritoryName, 'No territory')     AS CurrentTerritory,\n    COALESCE(t.TerritoryGroup, 'n/a')             AS CurrentTerritoryGroup,\n    sp.SalesQuota,\n    COALESCE(h.TerritoryAssignments, 0)           AS TerritoryAssignments\nFROM silver.sales_person AS sp\nJOIN silver.person AS p ON p.BusinessEntityID = sp.BusinessEntityID\nLEFT JOIN silver.sales_territory AS t ON t.TerritoryID = sp.TerritoryID\nLEFT JOIN hist AS h ON h.BusinessEntityID = sp.BusinessEntityID\nUNION ALL\nSELECT -1, 'No salesperson (online order)', 'n/a', 'n/a', CAST(NULL AS DECIMAL(19, 4)), 0\n",
  "dim_salesperson_scd2": "-- GOLD dim_salesperson_scd2: one row per salesperson per territory assignment (the SCD2 \"versions\").\n-- SalesPersonVersionKey = SalesPersonID * 100 + version_no (stable as long as history is only appended to).\nSELECT\n    s.SalesPersonID * 100 + s.version_no           AS SalesPersonVersionKey,\n    s.SalesPersonID,\n    CONCAT_WS(' ', p.FirstName, p.LastName)        AS SalesPerson,\n    COALESCE(s.TerritoryID, -1)                    AS TerritoryKey,\n    COALESCE(t.TerritoryName, 'No territory')      AS Territory,\n    t.TerritoryGroup,\n    s.valid_from, s.valid_to, s.is_current, s.version_no, s.version_desc, s.RecordSource\nFROM silver.salesperson_territory_scd2 AS s\nJOIN silver.person AS p ON p.BusinessEntityID = s.SalesPersonID\nLEFT JOIN silver.sales_territory AS t ON t.TerritoryID = s.TerritoryID\nUNION ALL\nSELECT -1, CAST(NULL AS INT), 'No salesperson (online order)', -1, 'Unknown', 'Unknown',\n       CAST('1900-01-01 00:00:00' AS TIMESTAMP), CAST('9999-12-31 00:00:00' AS TIMESTAMP), 1, 1, 1, 'Unknown member'\n",
  "dim_customer": "-- GOLD dim_customer: individual vs store, deduplicated with ROW_NUMBER over the natural key (store / person).\n-- A store has several Customer rows (one per contact). The master record is the one with the most orders.\nWITH order_activity AS (\n    SELECT CustomerID, COUNT(*) AS OrderCount, MAX(OrderDateTime) AS LastOrderDate\n    FROM silver.sales_order_header\n    GROUP BY CustomerID\n),\ncust AS (\n    SELECT\n        c.CustomerID, c.AccountNumber, c.CustomerType, c.StoreID,\n        s.StoreName,\n        CONCAT_WS(' ', p.FirstName, p.MiddleName, p.LastName) AS PersonName,\n        CASE WHEN c.StoreID IS NOT NULL THEN CONCAT('S', c.StoreID)\n             WHEN c.PersonID IS NOT NULL THEN CONCAT('P', c.PersonID)\n             ELSE CONCAT('C', c.CustomerID) END AS NaturalKey,\n        COALESCE(a.OrderCount, 0) AS OrderCount,\n        a.LastOrderDate\n    FROM silver.customer AS c\n    LEFT JOIN silver.person AS p ON p.BusinessEntityID = c.PersonID\n    LEFT JOIN silver.store  AS s ON s.BusinessEntityID = c.StoreID\n    LEFT JOIN order_activity AS a ON a.CustomerID = c.CustomerID\n),\nranked AS (\n    SELECT cust.*,\n           ROW_NUMBER() OVER (PARTITION BY NaturalKey ORDER BY OrderCount DESC, LastOrderDate DESC, CustomerID) AS rn,\n           COUNT(*)     OVER (PARTITION BY NaturalKey) AS RecordsForNaturalKey\n    FROM cust\n)\nSELECT\n    r.CustomerID AS CustomerKey,\n    r.AccountNumber,\n    r.CustomerType,\n    COALESCE(CASE r.CustomerType WHEN 'Store' THEN r.StoreName WHEN 'Individual' THEN r.PersonName END,\n             'Unknown customer') AS CustomerName,\n    CONCAT(COALESCE(CASE r.CustomerType WHEN 'Store' THEN r.StoreName WHEN 'Individual' THEN r.PersonName END,\n                    'Unknown customer'), ' (', r.CustomerID, ')') AS CustomerLabel,\n    CASE WHEN r.StoreID IS NOT NULL THEN r.PersonName END AS StoreContactName,\n    r.NaturalKey,\n    r.RecordsForNaturalKey,\n    CASE WHEN r.rn = 1 THEN 1 ELSE 0 END AS IsMasterRecord,\n    r.OrderCount,\n    CAST(r.LastOrderDate AS DATE) AS LastOrderDate\nFROM ranked AS r\n",
  "dim_product": "-- GOLD dim_product: Category > Subcategory hierarchy plus the CURRENT cost (cost-history row with EndDate IS NULL).\nWITH cur_cost AS (\n    SELECT ProductID, StandardCost,\n           ROW_NUMBER() OVER (PARTITION BY ProductID ORDER BY StartDate DESC) AS rn\n    FROM silver.product_cost_history\n    WHERE EndDate IS NULL\n)\nSELECT\n    p.ProductID                                  AS ProductKey,\n    p.ProductNumber,\n    p.ProductName,\n    COALESCE(c.CategoryName, 'Uncategorized')    AS Category,\n    COALESCE(sc.SubcategoryName, 'Uncategorized') AS Subcategory,\n    COALESCE(p.Color, 'n/a')                     AS Color,\n    CASE WHEN p.SellEndDate IS NULL AND p.DiscontinuedDate IS NULL THEN 'Active' ELSE 'Withdrawn' END AS SellStatus,\n    p.ListPrice                                  AS CurrentListPrice,\n    cc.StandardCost                              AS CurrentStandardCost,\n    CASE WHEN cc.ProductID IS NULL THEN 0 ELSE 1 END AS HasCurrentCostPeriod\nFROM silver.product AS p\nLEFT JOIN silver.product_subcategory AS sc ON sc.ProductSubcategoryID = p.ProductSubcategoryID\nLEFT JOIN silver.product_category    AS c  ON c.ProductCategoryID = sc.ProductCategoryID\nLEFT JOIN cur_cost AS cc ON cc.ProductID = p.ProductID AND cc.rn = 1\n",
  "fact_sales_order_line": "-- GOLD fact_sales_order_line. GRAIN: one row per order line (SalesOrderID, SalesOrderDetailID).\n-- Cost = the ProductCostHistory period valid on the order date.\n--   Correct inclusive-end test:  OrderDate >= StartDate AND (EndDate IS NULL OR OrderDate < EndDate + 1 day)\n--   (EndDate is the LAST day of the period; `OrderDate <= EndDate` would drop orders placed after midnight that day.)\n-- Joining cost history on ProductID alone would repeat each line once per cost period (fan-out): see dq_results #12.\n-- SalesPersonVersionKey = the SCD2 version valid on the order date (latest version if the order is later than the\n-- last period; -1 for online orders).\nSELECT\n    d.SalesOrderID,\n    d.SalesOrderDetailID,\n    h.SalesOrderNumber,\n    CAST(h.OrderDateTime AS DATE)                                              AS OrderDate,\n    YEAR(h.OrderDateTime) * 10000 + MONTH(h.OrderDateTime) * 100 + DAY(h.OrderDateTime) AS OrderDateKey,\n    h.CustomerID                                                               AS CustomerKey,\n    d.ProductID                                                                AS ProductKey,\n    COALESCE(h.SalesPersonID, -1)                                              AS SalesPersonKey,\n    COALESCE(sp.SalesPersonVersionKey, spl.SalesPersonVersionKey, -1)          AS SalesPersonVersionKey,\n    COALESCE(h.TerritoryID, -1)                                                AS TerritoryKey,\n    h.Channel,\n    h.StatusName                                                               AS OrderStatus,\n    h.StatusRoute,\n    d.OrderQty,\n    d.UnitPrice,\n    d.UnitPriceDiscount,\n    CAST(d.LineTotal AS DECIMAL(19, 6))                                        AS LineRevenue,\n    COALESCE(ch.StandardCost, p.StandardCost)                                  AS UnitCost,\n    CAST(d.OrderQty * COALESCE(ch.StandardCost, p.StandardCost) AS DECIMAL(19, 6)) AS LineCost,\n    CAST(d.LineTotal - d.OrderQty * COALESCE(ch.StandardCost, p.StandardCost) AS DECIMAL(19, 6)) AS LineMargin,\n    CASE WHEN ch.ProductID IS NULL THEN 'Product table (no cost period)' ELSE 'ProductCostHistory' END AS CostSource\nFROM silver.sales_order_detail AS d\nJOIN silver.sales_order_header AS h ON h.SalesOrderID = d.SalesOrderID\nJOIN silver.product AS p ON p.ProductID = d.ProductID\nLEFT JOIN silver.product_cost_history AS ch\n       ON ch.ProductID = d.ProductID\n      AND h.OrderDateTime >= ch.StartDate\n      AND (ch.EndDate IS NULL OR h.OrderDateTime < CAST(DATE_ADD(ch.EndDate, 1) AS TIMESTAMP))\nLEFT JOIN gold.dim_salesperson_scd2 AS sp\n       ON sp.SalesPersonID = h.SalesPersonID\n      AND h.OrderDateTime >= sp.valid_from AND h.OrderDateTime < sp.valid_to\nLEFT JOIN gold.dim_salesperson_scd2 AS spl\n       ON spl.SalesPersonID = h.SalesPersonID AND spl.version_desc = 1\n",
  "fact_order_header": "-- GOLD fact_order_header: one row per order, with header SubTotal vs SUM(LineTotal) reconciliation.\nWITH lines AS (\n    SELECT SalesOrderID, COUNT(*) AS LineCount, SUM(LineTotal) AS LineSum\n    FROM silver.sales_order_detail\n    GROUP BY SalesOrderID\n)\nSELECT\n    h.SalesOrderID,\n    h.SalesOrderNumber,\n    CAST(h.OrderDateTime AS DATE)           AS OrderDate,\n    h.CustomerID                            AS CustomerKey,\n    COALESCE(h.SalesPersonID, -1)           AS SalesPersonKey,\n    COALESCE(h.TerritoryID, -1)             AS TerritoryKey,\n    h.Channel,\n    h.StatusName                            AS OrderStatus,\n    h.SubTotal                              AS HeaderSubTotal,\n    h.TaxAmt, h.Freight, h.TotalDue,\n    COALESCE(l.LineCount, 0)                AS LineCount,\n    CAST(COALESCE(l.LineSum, 0) AS DECIMAL(19, 6)) AS LineSum,\n    CAST(h.SubTotal - COALESCE(l.LineSum, 0) AS DECIMAL(19, 6)) AS ReconDifference,\n    CASE WHEN l.SalesOrderID IS NULL THEN 'No lines'\n         WHEN ABS(h.SubTotal - l.LineSum) >= 0.01 THEN 'Mismatch'\n         ELSE 'Match' END                   AS ReconStatus\nFROM silver.sales_order_header AS h\nLEFT JOIN lines AS l ON l.SalesOrderID = h.SalesOrderID\n",
  "dq_results": "-- GOLD dq_results: one row per check. severity 'Error' with failed_rows > 0 stops the pipeline (see quality.evaluate_dq).\nSELECT 1 AS check_id, 'Orders without any line' AS check_name, 'Error' AS severity,\n       CAST((SELECT COUNT(*) FROM gold.fact_order_header WHERE LineCount = 0) AS BIGINT) AS failed_rows\nUNION ALL SELECT 2, 'Order lines without a header', 'Error',\n       CAST((SELECT COUNT(*) FROM silver.sales_order_detail d\n             WHERE NOT EXISTS (SELECT 1 FROM silver.sales_order_header h WHERE h.SalesOrderID = d.SalesOrderID)) AS BIGINT)\nUNION ALL SELECT 3, 'Header SubTotal <> SUM(LineTotal) (tolerance 0.01)', 'Error',\n       CAST((SELECT COUNT(*) FROM gold.fact_order_header WHERE ReconStatus = 'Mismatch') AS BIGINT)\nUNION ALL SELECT 4, 'Orphan CustomerKey (fact -> dim_customer)', 'Error',\n       CAST((SELECT COUNT(*) FROM gold.fact_sales_order_line f\n             WHERE NOT EXISTS (SELECT 1 FROM gold.dim_customer d WHERE d.CustomerKey = f.CustomerKey)) AS BIGINT)\nUNION ALL SELECT 5, 'Orphan ProductKey (fact -> dim_product)', 'Error',\n       CAST((SELECT COUNT(*) FROM gold.fact_sales_order_line f\n             WHERE NOT EXISTS (SELECT 1 FROM gold.dim_product d WHERE d.ProductKey = f.ProductKey)) AS BIGINT)\nUNION ALL SELECT 6, 'Orphan TerritoryKey (fact -> dim_territory)', 'Error',\n       CAST((SELECT COUNT(*) FROM gold.fact_sales_order_line f\n             WHERE NOT EXISTS (SELECT 1 FROM gold.dim_territory d WHERE d.TerritoryKey = f.TerritoryKey)) AS BIGINT)\nUNION ALL SELECT 7, 'Orphan SalesPersonKey (fact -> dim_salesperson)', 'Error',\n       CAST((SELECT COUNT(*) FROM gold.fact_sales_order_line f\n             WHERE NOT EXISTS (SELECT 1 FROM gold.dim_salesperson d WHERE d.SalesPersonKey = f.SalesPersonKey)) AS BIGINT)\nUNION ALL SELECT 8, 'Orphan OrderDateKey (fact -> dim_date)', 'Error',\n       CAST((SELECT COUNT(*) FROM gold.fact_sales_order_line f\n             WHERE NOT EXISTS (SELECT 1 FROM gold.dim_date d WHERE d.DateKey = f.OrderDateKey)) AS BIGINT)\nUNION ALL SELECT 9, 'Orphan SalesPersonVersionKey (fact -> dim_salesperson_scd2)', 'Error',\n       CAST((SELECT COUNT(*) FROM gold.fact_sales_order_line f\n             WHERE NOT EXISTS (SELECT 1 FROM gold.dim_salesperson_scd2 d WHERE d.SalesPersonVersionKey = f.SalesPersonVersionKey)) AS BIGINT)\nUNION ALL SELECT 10, 'Fact grain: duplicate order lines', 'Error',\n       CAST((SELECT COUNT(*) - COUNT(DISTINCT CONCAT(SalesOrderID, '-', SalesOrderDetailID)) FROM gold.fact_sales_order_line) AS BIGINT)\nUNION ALL SELECT 11, 'Fact rows minus silver detail rows (must be 0)', 'Error',\n       CAST((SELECT COUNT(*) FROM gold.fact_sales_order_line) - (SELECT COUNT(*) FROM silver.sales_order_detail) AS BIGINT)\nUNION ALL SELECT 12, 'BAD-JOIN DEMO: extra rows if cost history were joined on ProductID only', 'Info',\n       CAST((SELECT COUNT(*) FROM silver.sales_order_detail d\n             JOIN silver.product_cost_history h ON h.ProductID = d.ProductID)\n          - (SELECT COUNT(*) FROM silver.sales_order_detail) AS BIGINT)\nUNION ALL SELECT 13, 'Order lines with no cost period (fallback to Product.StandardCost)', 'Warning',\n       CAST((SELECT COUNT(*) FROM gold.fact_sales_order_line WHERE CostSource <> 'ProductCostHistory') AS BIGINT)\nUNION ALL SELECT 14, 'Quarantined order headers', 'Warning',\n       CAST((SELECT COUNT(*) FROM silver_quarantine.sales_order_header) AS BIGINT)\nUNION ALL SELECT 15, 'Quarantined order lines', 'Warning',\n       CAST((SELECT COUNT(*) FROM silver_quarantine.sales_order_detail) AS BIGINT)\nUNION ALL SELECT 16, 'Row conservation: bronze order headers vs silver + quarantine', 'Error',\n       CAST((SELECT COUNT(DISTINCT SalesOrderID) FROM bronze.salesorderheader)\n          - (SELECT COUNT(*) FROM silver.sales_order_header)\n          - (SELECT COUNT(*) FROM silver_quarantine.sales_order_header) AS BIGINT)\nUNION ALL SELECT 17, 'Row conservation: bronze order lines vs silver + quarantine', 'Error',\n       CAST((SELECT COUNT(*) FROM (SELECT DISTINCT SalesOrderID, SalesOrderDetailID FROM bronze.salesorderdetail) x)\n          - (SELECT COUNT(*) FROM silver.sales_order_detail)\n          - (SELECT COUNT(*) FROM silver_quarantine.sales_order_detail) AS BIGINT)\n"
}
print(f'Loaded {len(GOLD_SQL)} gold SQL texts')

# %%  CELL 8 (md)
# ## Build dim_date and the rest of the star schema

# %%  CELL 9 (code)
# dim_date from the order-date range (whole years).
bounds = spark.sql(  # noqa: F821
    f"SELECT MIN(OrderDateTime) AS lo, MAX(OrderDateTime) AS hi FROM {silver_name('sales_order_header')}"
).collect()[0]
start, end = date_dim_bounds(bounds["lo"].date(), bounds["hi"].date())
save_delta(spark.createDataFrame([Row(**r) for r in build_date_dim(start, end)]), gold_name("dim_date"))  # noqa: F821
print(f"dim_date: {load_table(gold_name('dim_date')).count():,} rows ({start} .. {end})")

for table in GOLD_TABLES:
    if table == "dim_date":
        continue
    save_delta(spark.sql(qualify_sql(GOLD_SQL[table])), gold_name(table))  # noqa: F821
    print(f"{table}: {load_table(gold_name(table)).count():,} rows")

# %%  CELL 10 (md)
# ## Data-quality gate (blocking Errors fail the notebook)

# %%  CELL 11 (code)
results = [r.asDict() for r in
           load_table(gold_name("dq_results")).orderBy("check_id").collect()]
print(format_report(results))
verdict = evaluate_dq(results)
if verdict["errors"]:
    raise DataQualityError(
        f"{len(verdict['errors'])} blocking data-quality check(s) failed: "
        + "; ".join(e["check_name"] for e in verdict["errors"])
    )

exit_notebook(f"gold ok batch={BATCH_ID} warnings={len(verdict['warnings'])}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
