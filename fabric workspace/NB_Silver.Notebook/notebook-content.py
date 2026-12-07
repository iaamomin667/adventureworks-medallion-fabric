# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "036dc2cb-f88e-4e52-8def-6a4c86480038",
# META       "default_lakehouse_name": "LH_Silver",
# META       "default_lakehouse_workspace_id": "6ce1d947-9925-4a3a-bc47-5840b3791832",
# META       "known_lakehouses": [
# META         {
# META           "id": "b5fc74f5-526b-4f96-a29e-333751c1218e"
# META         },
# META         {
# META           "id": "036dc2cb-f88e-4e52-8def-6a4c86480038"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# NB_Silver — paste-ready Fabric notebook
# Paste one CELL block at a time into a new Fabric notebook (PySpark).
# Or paste the whole file and split at the '# %%' lines.
# In Fabric, mark the parameters cell: cell '...' menu -> Toggle parameter cell.
# Attach the lakehouses listed in the first markdown cell before you run.

# %%  CELL 1 (md)
# # NB_Silver
#
# Cleansed, typed, deduplicated silver tables in `LH_Silver`.
#
# For each entity the notebook runs the **same Spark SQL** as the Databricks package (`sql/silver/*.sql`):
#
# - `TRY_CAST` type conversion (bad values become null instead of failing the job)
# - `ROW_NUMBER() ... ORDER BY ModifiedDate DESC, _ingested_at DESC` keeps the latest version per key
# - status routing (Open / Fulfilled / Exception) and channel (Online / Reseller)
# - rows that break a rule get a `quarantine_reason` and go to `LH_Silver.quarantine_<entity>`
# - SCD Type 2 for salesperson territory (`salesperson_territory_scd2`)
#
# **Attach lakehouses:** default = `LH_Silver`, also add `LH_Bronze`.
# Run **after** `PL_Bronze_Ingest` and (recommended) `NB_Bronze_Audit`.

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
SILVER_SQL = {
  "sales_order_header": "-- SILVER sales_order_header: dedup (ROW_NUMBER), type casting, status routing, channel, quarantine reason.\n-- Contract: every silver query returns the business columns + quarantine_reason (NULL = good row).\nWITH ranked AS (\n    SELECT b.*,\n           ROW_NUMBER() OVER (PARTITION BY b.SalesOrderID\n                              ORDER BY TRY_CAST(b.ModifiedDate AS TIMESTAMP) DESC, b._ingested_at DESC) AS rn\n    FROM bronze.salesorderheader AS b\n),\ntyped AS (\n    SELECT\n        TRY_CAST(SalesOrderID AS INT)              AS SalesOrderID,\n        TRIM(SalesOrderNumber)                     AS SalesOrderNumber,\n        TRY_CAST(OrderDate AS TIMESTAMP)           AS OrderDateTime,\n        TRY_CAST(DueDate AS TIMESTAMP)             AS DueDateTime,\n        TRY_CAST(ShipDate AS TIMESTAMP)            AS ShipDateTime,\n        TRY_CAST(Status AS INT)                    AS StatusCode,\n        TRY_CAST(OnlineOrderFlag AS INT)           AS OnlineOrderFlag,\n        TRY_CAST(CustomerID AS INT)                AS CustomerID,\n        TRY_CAST(SalesPersonID AS INT)             AS SalesPersonID,\n        TRY_CAST(TerritoryID AS INT)               AS TerritoryID,\n        TRY_CAST(SubTotal AS DECIMAL(19, 4))       AS SubTotal,\n        TRY_CAST(TaxAmt AS DECIMAL(19, 4))         AS TaxAmt,\n        TRY_CAST(Freight AS DECIMAL(19, 4))        AS Freight,\n        TRY_CAST(TotalDue AS DECIMAL(19, 4))       AS TotalDue,\n        TRY_CAST(ModifiedDate AS TIMESTAMP)        AS ModifiedDate,\n        _batch_id\n    FROM ranked\n    WHERE rn = 1\n)\nSELECT\n    t.*,\n    CASE t.StatusCode WHEN 1 THEN 'In process' WHEN 2 THEN 'Approved' WHEN 3 THEN 'Backordered'\n                      WHEN 4 THEN 'Rejected' WHEN 5 THEN 'Shipped' WHEN 6 THEN 'Cancelled'\n                      ELSE 'Unknown' END                                   AS StatusName,\n    CASE WHEN t.StatusCode IN (1, 2, 3) THEN 'Open'\n         WHEN t.StatusCode = 5 THEN 'Fulfilled'\n         WHEN t.StatusCode IN (4, 6) THEN 'Exception'\n         ELSE 'Unmapped' END                                               AS StatusRoute,\n    CASE WHEN t.OnlineOrderFlag = 1 THEN 'Online' ELSE 'Reseller' END      AS Channel,\n    CASE WHEN t.SalesOrderID IS NULL THEN 'missing SalesOrderID'\n         WHEN t.OrderDateTime IS NULL THEN 'missing OrderDate'\n         WHEN t.CustomerID IS NULL THEN 'missing CustomerID'\n         WHEN t.ShipDateTime < t.OrderDateTime THEN 'ShipDate before OrderDate'\n         WHEN t.SubTotal < 0 THEN 'negative SubTotal'\n    END                                                                    AS quarantine_reason\nFROM typed AS t\n",
  "sales_order_detail": "-- SILVER sales_order_detail: grain = one order line. Dedup on (SalesOrderID, SalesOrderDetailID).\nWITH ranked AS (\n    SELECT b.*,\n           ROW_NUMBER() OVER (PARTITION BY b.SalesOrderID, b.SalesOrderDetailID\n                              ORDER BY TRY_CAST(b.ModifiedDate AS TIMESTAMP) DESC, b._ingested_at DESC) AS rn\n    FROM bronze.salesorderdetail AS b\n),\ntyped AS (\n    SELECT\n        TRY_CAST(SalesOrderID AS INT)              AS SalesOrderID,\n        TRY_CAST(SalesOrderDetailID AS INT)        AS SalesOrderDetailID,\n        TRY_CAST(ProductID AS INT)                 AS ProductID,\n        TRY_CAST(OrderQty AS INT)                  AS OrderQty,\n        TRY_CAST(UnitPrice AS DECIMAL(19, 4))      AS UnitPrice,\n        TRY_CAST(UnitPriceDiscount AS DECIMAL(19, 4)) AS UnitPriceDiscount,\n        TRY_CAST(LineTotal AS DECIMAL(38, 6))      AS LineTotal,\n        TRY_CAST(ModifiedDate AS TIMESTAMP)        AS ModifiedDate,\n        _batch_id\n    FROM ranked\n    WHERE rn = 1\n)\nSELECT\n    t.*,\n    CASE WHEN t.SalesOrderID IS NULL OR t.SalesOrderDetailID IS NULL THEN 'missing key'\n         WHEN t.ProductID IS NULL THEN 'missing ProductID'\n         WHEN t.OrderQty IS NULL OR t.OrderQty <= 0 THEN 'non-positive OrderQty'\n         WHEN t.UnitPrice IS NULL OR t.UnitPrice < 0 THEN 'negative UnitPrice'\n         WHEN t.UnitPriceDiscount IS NULL OR t.UnitPriceDiscount < 0 OR t.UnitPriceDiscount > 1\n              THEN 'UnitPriceDiscount outside 0..1'\n    END AS quarantine_reason\nFROM typed AS t\n",
  "customer": "-- SILVER customer: one row per CustomerID (latest version). Store/individual typing happens here, master-record rule in gold.\nWITH ranked AS (\n    SELECT b.*,\n           ROW_NUMBER() OVER (PARTITION BY b.CustomerID\n                              ORDER BY TRY_CAST(b.ModifiedDate AS TIMESTAMP) DESC, b._ingested_at DESC) AS rn\n    FROM bronze.customer AS b\n),\ntyped AS (\n    SELECT\n        TRY_CAST(CustomerID AS INT)   AS CustomerID,\n        TRY_CAST(PersonID AS INT)     AS PersonID,\n        TRY_CAST(StoreID AS INT)      AS StoreID,\n        TRY_CAST(TerritoryID AS INT)  AS TerritoryID,\n        TRIM(AccountNumber)           AS AccountNumber,\n        TRY_CAST(ModifiedDate AS TIMESTAMP) AS ModifiedDate\n    FROM ranked\n    WHERE rn = 1\n)\nSELECT t.*,\n       CASE WHEN t.StoreID IS NOT NULL THEN 'Store'\n            WHEN t.PersonID IS NOT NULL THEN 'Individual'\n            ELSE 'Unknown' END AS CustomerType,\n       CASE WHEN t.CustomerID IS NULL THEN 'missing CustomerID' END AS quarantine_reason\nFROM typed AS t\n",
  "person": "-- SILVER person: names only (the Demographics XML stays in bronze).\nWITH ranked AS (\n    SELECT b.*,\n           ROW_NUMBER() OVER (PARTITION BY b.BusinessEntityID\n                              ORDER BY TRY_CAST(b.ModifiedDate AS TIMESTAMP) DESC, b._ingested_at DESC) AS rn\n    FROM bronze.person AS b\n)\nSELECT\n    TRY_CAST(BusinessEntityID AS INT) AS BusinessEntityID,\n    TRIM(PersonType)                  AS PersonType,\n    TRIM(FirstName)                   AS FirstName,\n    TRIM(MiddleName)                  AS MiddleName,\n    TRIM(LastName)                    AS LastName,\n    TRY_CAST(ModifiedDate AS TIMESTAMP) AS ModifiedDate,\n    CASE WHEN BusinessEntityID IS NULL THEN 'missing BusinessEntityID' END AS quarantine_reason\nFROM ranked\nWHERE rn = 1\n",
  "store": "-- SILVER store\nWITH ranked AS (\n    SELECT b.*,\n           ROW_NUMBER() OVER (PARTITION BY b.BusinessEntityID\n                              ORDER BY TRY_CAST(b.ModifiedDate AS TIMESTAMP) DESC, b._ingested_at DESC) AS rn\n    FROM bronze.store AS b\n)\nSELECT\n    TRY_CAST(BusinessEntityID AS INT) AS BusinessEntityID,\n    TRIM(Name)                        AS StoreName,\n    TRY_CAST(SalesPersonID AS INT)    AS SalesPersonID,\n    TRY_CAST(ModifiedDate AS TIMESTAMP) AS ModifiedDate,\n    CASE WHEN BusinessEntityID IS NULL THEN 'missing BusinessEntityID' END AS quarantine_reason\nFROM ranked\nWHERE rn = 1\n",
  "product": "-- SILVER product\nWITH ranked AS (\n    SELECT b.*,\n           ROW_NUMBER() OVER (PARTITION BY b.ProductID\n                              ORDER BY TRY_CAST(b.ModifiedDate AS TIMESTAMP) DESC, b._ingested_at DESC) AS rn\n    FROM bronze.product AS b\n),\ntyped AS (\n    SELECT\n        TRY_CAST(ProductID AS INT)             AS ProductID,\n        TRIM(ProductNumber)                    AS ProductNumber,\n        TRIM(Name)                             AS ProductName,\n        TRIM(Color)                            AS Color,\n        TRY_CAST(StandardCost AS DECIMAL(19, 4)) AS StandardCost,\n        TRY_CAST(ListPrice AS DECIMAL(19, 4))  AS ListPrice,\n        TRY_CAST(ProductSubcategoryID AS INT)  AS ProductSubcategoryID,\n        TRY_CAST(SellStartDate AS TIMESTAMP)   AS SellStartDate,\n        TRY_CAST(SellEndDate AS TIMESTAMP)     AS SellEndDate,\n        TRY_CAST(DiscontinuedDate AS TIMESTAMP) AS DiscontinuedDate,\n        TRY_CAST(ModifiedDate AS TIMESTAMP)    AS ModifiedDate\n    FROM ranked\n    WHERE rn = 1\n)\nSELECT t.*,\n       CASE WHEN t.ProductID IS NULL THEN 'missing ProductID'\n            WHEN t.StandardCost < 0 OR t.ListPrice < 0 THEN 'negative price or cost'\n       END AS quarantine_reason\nFROM typed AS t\n",
  "product_subcategory": "-- SILVER product_subcategory\nWITH ranked AS (\n    SELECT b.*,\n           ROW_NUMBER() OVER (PARTITION BY b.ProductSubcategoryID\n                              ORDER BY TRY_CAST(b.ModifiedDate AS TIMESTAMP) DESC, b._ingested_at DESC) AS rn\n    FROM bronze.productsubcategory AS b\n)\nSELECT\n    TRY_CAST(ProductSubcategoryID AS INT) AS ProductSubcategoryID,\n    TRY_CAST(ProductCategoryID AS INT)    AS ProductCategoryID,\n    TRIM(Name)                            AS SubcategoryName,\n    TRY_CAST(ModifiedDate AS TIMESTAMP)   AS ModifiedDate,\n    CASE WHEN ProductSubcategoryID IS NULL THEN 'missing key' END AS quarantine_reason\nFROM ranked\nWHERE rn = 1\n",
  "product_category": "-- SILVER product_category\nWITH ranked AS (\n    SELECT b.*,\n           ROW_NUMBER() OVER (PARTITION BY b.ProductCategoryID\n                              ORDER BY TRY_CAST(b.ModifiedDate AS TIMESTAMP) DESC, b._ingested_at DESC) AS rn\n    FROM bronze.productcategory AS b\n)\nSELECT\n    TRY_CAST(ProductCategoryID AS INT) AS ProductCategoryID,\n    TRIM(Name)                         AS CategoryName,\n    TRY_CAST(ModifiedDate AS TIMESTAMP) AS ModifiedDate,\n    CASE WHEN ProductCategoryID IS NULL THEN 'missing key' END AS quarantine_reason\nFROM ranked\nWHERE rn = 1\n",
  "sales_territory": "-- SILVER sales_territory (`Group` is a reserved word, so it is quoted)\nWITH ranked AS (\n    SELECT b.*,\n           ROW_NUMBER() OVER (PARTITION BY b.TerritoryID\n                              ORDER BY TRY_CAST(b.ModifiedDate AS TIMESTAMP) DESC, b._ingested_at DESC) AS rn\n    FROM bronze.salesterritory AS b\n)\nSELECT\n    TRY_CAST(TerritoryID AS INT) AS TerritoryID,\n    TRIM(Name)                   AS TerritoryName,\n    TRIM(CountryRegionCode)      AS CountryRegionCode,\n    TRIM(`Group`)                AS TerritoryGroup,\n    TRY_CAST(ModifiedDate AS TIMESTAMP) AS ModifiedDate,\n    CASE WHEN TerritoryID IS NULL THEN 'missing TerritoryID' END AS quarantine_reason\nFROM ranked\nWHERE rn = 1\n",
  "sales_person": "-- SILVER sales_person\nWITH ranked AS (\n    SELECT b.*,\n           ROW_NUMBER() OVER (PARTITION BY b.BusinessEntityID\n                              ORDER BY TRY_CAST(b.ModifiedDate AS TIMESTAMP) DESC, b._ingested_at DESC) AS rn\n    FROM bronze.salesperson AS b\n)\nSELECT\n    TRY_CAST(BusinessEntityID AS INT)        AS BusinessEntityID,\n    TRY_CAST(TerritoryID AS INT)             AS TerritoryID,\n    TRY_CAST(SalesQuota AS DECIMAL(19, 4))   AS SalesQuota,\n    TRY_CAST(ModifiedDate AS TIMESTAMP)      AS ModifiedDate,\n    CASE WHEN BusinessEntityID IS NULL THEN 'missing BusinessEntityID' END AS quarantine_reason\nFROM ranked\nWHERE rn = 1\n",
  "sales_territory_history": "-- SILVER sales_territory_history: source of the SCD2. A period that ends before it starts is quarantined.\nWITH ranked AS (\n    SELECT b.*,\n           ROW_NUMBER() OVER (PARTITION BY b.BusinessEntityID, b.StartDate\n                              ORDER BY TRY_CAST(b.ModifiedDate AS TIMESTAMP) DESC, b._ingested_at DESC) AS rn\n    FROM bronze.salesterritoryhistory AS b\n),\ntyped AS (\n    SELECT\n        TRY_CAST(BusinessEntityID AS INT) AS BusinessEntityID,\n        TRY_CAST(TerritoryID AS INT)      AS TerritoryID,\n        TRY_CAST(StartDate AS TIMESTAMP)  AS StartDate,\n        TRY_CAST(EndDate AS TIMESTAMP)    AS EndDate,\n        TRY_CAST(ModifiedDate AS TIMESTAMP) AS ModifiedDate\n    FROM ranked\n    WHERE rn = 1\n)\nSELECT t.*,\n       CASE WHEN t.BusinessEntityID IS NULL OR t.StartDate IS NULL THEN 'missing key'\n            WHEN t.EndDate < t.StartDate THEN 'EndDate before StartDate'\n       END AS quarantine_reason\nFROM typed AS t\n",
  "product_cost_history": "-- SILVER product_cost_history: cost periods. EndDate is the LAST day of a period (inclusive).\nWITH ranked AS (\n    SELECT b.*,\n           ROW_NUMBER() OVER (PARTITION BY b.ProductID, b.StartDate\n                              ORDER BY TRY_CAST(b.ModifiedDate AS TIMESTAMP) DESC, b._ingested_at DESC) AS rn\n    FROM bronze.productcosthistory AS b\n),\ntyped AS (\n    SELECT\n        TRY_CAST(ProductID AS INT)               AS ProductID,\n        TRY_CAST(StartDate AS TIMESTAMP)         AS StartDate,\n        TRY_CAST(EndDate AS TIMESTAMP)           AS EndDate,\n        TRY_CAST(StandardCost AS DECIMAL(19, 4)) AS StandardCost,\n        TRY_CAST(ModifiedDate AS TIMESTAMP)      AS ModifiedDate\n    FROM ranked\n    WHERE rn = 1\n)\nSELECT t.*,\n       CASE WHEN t.ProductID IS NULL OR t.StartDate IS NULL THEN 'missing key'\n            WHEN t.EndDate < t.StartDate THEN 'EndDate before StartDate'\n            WHEN t.StandardCost < 0 THEN 'negative StandardCost'\n       END AS quarantine_reason\nFROM typed AS t\n",
  "salesperson_territory_scd2": "-- SILVER salesperson_territory_scd2: Type 2 slowly changing dimension built with LEAD over StartDate.\n--   valid_from = StartDate (inclusive)           valid_to = next StartDate (exclusive) | EndDate + 1 day | 9999-12-31\n--   is_current = no next version and no EndDate  version_desc = 1 -> latest version (fact fallback)\n-- Salespeople with no history rows get one sentinel version from 1900-01-01 so their orders still resolve a key.\n-- Reads SILVER tables (already deduped and validated), not bronze.\nWITH hist AS (\n    SELECT h.BusinessEntityID AS SalesPersonID,\n           h.TerritoryID,\n           h.StartDate        AS valid_from,\n           LEAD(h.StartDate) OVER (PARTITION BY h.BusinessEntityID ORDER BY h.StartDate) AS next_start,\n           h.EndDate          AS SourceEndDate,\n           'SalesTerritoryHistory' AS RecordSource\n    FROM silver.sales_territory_history AS h\n    UNION ALL\n    SELECT sp.BusinessEntityID, sp.TerritoryID,\n           CAST('1900-01-01 00:00:00' AS TIMESTAMP),\n           CAST(NULL AS TIMESTAMP), CAST(NULL AS TIMESTAMP),\n           'SalesPerson (no history rows; 1900-01-01 = sentinel)'\n    FROM silver.sales_person AS sp\n    WHERE NOT EXISTS (SELECT 1 FROM silver.sales_territory_history AS h WHERE h.BusinessEntityID = sp.BusinessEntityID)\n)\nSELECT\n    x.SalesPersonID,\n    x.TerritoryID,\n    x.valid_from,\n    COALESCE(x.next_start, CAST(DATE_ADD(x.SourceEndDate, 1) AS TIMESTAMP), CAST('9999-12-31 00:00:00' AS TIMESTAMP)) AS valid_to,\n    CASE WHEN x.next_start IS NULL AND x.SourceEndDate IS NULL THEN 1 ELSE 0 END AS is_current,\n    ROW_NUMBER() OVER (PARTITION BY x.SalesPersonID ORDER BY x.valid_from)       AS version_no,\n    ROW_NUMBER() OVER (PARTITION BY x.SalesPersonID ORDER BY x.valid_from DESC)  AS version_desc,\n    x.SourceEndDate,\n    x.RecordSource,\n    CAST(NULL AS STRING) AS quarantine_reason\nFROM hist AS x\n"
}
print(f'Loaded {len(SILVER_SQL)} silver SQL texts')

# %%  CELL 6 (md)
# ## Transform each entity and split quarantine rows

# %%  CELL 7 (code)
report = []
for entity in SILVER_ENTITIES:
    staged = spark.sql(qualify_sql(SILVER_SQL[entity]))  # noqa: F821
    good = staged.where(F.col("quarantine_reason").isNull()).drop("quarantine_reason")
    bad = (staged.where(F.col("quarantine_reason").isNotNull())
                 .withColumn("_quarantined_at", F.current_timestamp())
                 .withColumn("_quarantine_batch_id", F.lit(BATCH_ID)))
    # Rebuilt from bronze every run, so overwrite is idempotent.
    save_delta(good, silver_name(entity))
    save_delta(bad, quarantine_name(entity))
    n_good = load_table(silver_name(entity)).count()
    n_bad = load_table(quarantine_name(entity)).count()
    report.append((entity, n_good, n_bad))
    print(f"{entity}: {n_good:,} good, {n_bad:,} quarantined")

print()
print(f"{'entity':<32} {'silver':>10} {'quarantine':>12}")
for entity, n_good, n_bad in report:
    print(f"{entity:<32} {n_good:>10,} {n_bad:>12,}")

exit_notebook(
    f"silver ok batch={BATCH_ID} entities={len(report)} quarantined={sum(r[2] for r in report)}"
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
