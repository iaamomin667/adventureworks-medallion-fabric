# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# CELL ********************

# NB_DQ_Checks — paste-ready Fabric notebook
# Paste one CELL block at a time into a new Fabric notebook (PySpark).
# Or paste the whole file and split at the '# %%' lines.
# In Fabric, mark the parameters cell: cell '...' menu -> Toggle parameter cell.
# Attach the lakehouses listed in the first markdown cell before you run.

# %%  CELL 1 (md)
# # NB_DQ_Checks
#
# Reconciliation and quality report against `LH_Gold` (recomputes the 17 checks, so you can run this notebook on its own).
#
# On the AdventureWorks2025 copy this package was built against, you should see:
#
# | KPI | Expected |
# |---|---|
# | Order lines (`fact_sales_order_line`) | **121,317** |
# | Orders (`fact_order_header`) | **31,465** |
# | Revenue (`SUM(LineRevenue)`) | **≈ 109,846,381.40** |
#
# A few cents of difference can appear if a tool rounds each line to 4 decimals (Power BI did; gold keeps exact `LineTotal` at 6 decimals, which sums to 109,846,381.3999 ≈ .40).
#
# Severity **Error** with `failed_rows > 0` raises and fails the pipeline. Warnings are printed (for example, lines with no cost period). Info is informational (including a bad-join demo).
#
# **Attach lakehouses:** default = `LH_Gold`, also add `LH_Silver` and `LH_Bronze`.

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
DQ_SQL = "-- GOLD dq_results: one row per check. severity 'Error' with failed_rows > 0 stops the pipeline (see quality.evaluate_dq).\nSELECT 1 AS check_id, 'Orders without any line' AS check_name, 'Error' AS severity,\n       CAST((SELECT COUNT(*) FROM gold.fact_order_header WHERE LineCount = 0) AS BIGINT) AS failed_rows\nUNION ALL SELECT 2, 'Order lines without a header', 'Error',\n       CAST((SELECT COUNT(*) FROM silver.sales_order_detail d\n             WHERE NOT EXISTS (SELECT 1 FROM silver.sales_order_header h WHERE h.SalesOrderID = d.SalesOrderID)) AS BIGINT)\nUNION ALL SELECT 3, 'Header SubTotal <> SUM(LineTotal) (tolerance 0.01)', 'Error',\n       CAST((SELECT COUNT(*) FROM gold.fact_order_header WHERE ReconStatus = 'Mismatch') AS BIGINT)\nUNION ALL SELECT 4, 'Orphan CustomerKey (fact -> dim_customer)', 'Error',\n       CAST((SELECT COUNT(*) FROM gold.fact_sales_order_line f\n             WHERE NOT EXISTS (SELECT 1 FROM gold.dim_customer d WHERE d.CustomerKey = f.CustomerKey)) AS BIGINT)\nUNION ALL SELECT 5, 'Orphan ProductKey (fact -> dim_product)', 'Error',\n       CAST((SELECT COUNT(*) FROM gold.fact_sales_order_line f\n             WHERE NOT EXISTS (SELECT 1 FROM gold.dim_product d WHERE d.ProductKey = f.ProductKey)) AS BIGINT)\nUNION ALL SELECT 6, 'Orphan TerritoryKey (fact -> dim_territory)', 'Error',\n       CAST((SELECT COUNT(*) FROM gold.fact_sales_order_line f\n             WHERE NOT EXISTS (SELECT 1 FROM gold.dim_territory d WHERE d.TerritoryKey = f.TerritoryKey)) AS BIGINT)\nUNION ALL SELECT 7, 'Orphan SalesPersonKey (fact -> dim_salesperson)', 'Error',\n       CAST((SELECT COUNT(*) FROM gold.fact_sales_order_line f\n             WHERE NOT EXISTS (SELECT 1 FROM gold.dim_salesperson d WHERE d.SalesPersonKey = f.SalesPersonKey)) AS BIGINT)\nUNION ALL SELECT 8, 'Orphan OrderDateKey (fact -> dim_date)', 'Error',\n       CAST((SELECT COUNT(*) FROM gold.fact_sales_order_line f\n             WHERE NOT EXISTS (SELECT 1 FROM gold.dim_date d WHERE d.DateKey = f.OrderDateKey)) AS BIGINT)\nUNION ALL SELECT 9, 'Orphan SalesPersonVersionKey (fact -> dim_salesperson_scd2)', 'Error',\n       CAST((SELECT COUNT(*) FROM gold.fact_sales_order_line f\n             WHERE NOT EXISTS (SELECT 1 FROM gold.dim_salesperson_scd2 d WHERE d.SalesPersonVersionKey = f.SalesPersonVersionKey)) AS BIGINT)\nUNION ALL SELECT 10, 'Fact grain: duplicate order lines', 'Error',\n       CAST((SELECT COUNT(*) - COUNT(DISTINCT CONCAT(SalesOrderID, '-', SalesOrderDetailID)) FROM gold.fact_sales_order_line) AS BIGINT)\nUNION ALL SELECT 11, 'Fact rows minus silver detail rows (must be 0)', 'Error',\n       CAST((SELECT COUNT(*) FROM gold.fact_sales_order_line) - (SELECT COUNT(*) FROM silver.sales_order_detail) AS BIGINT)\nUNION ALL SELECT 12, 'BAD-JOIN DEMO: extra rows if cost history were joined on ProductID only', 'Info',\n       CAST((SELECT COUNT(*) FROM silver.sales_order_detail d\n             JOIN silver.product_cost_history h ON h.ProductID = d.ProductID)\n          - (SELECT COUNT(*) FROM silver.sales_order_detail) AS BIGINT)\nUNION ALL SELECT 13, 'Order lines with no cost period (fallback to Product.StandardCost)', 'Warning',\n       CAST((SELECT COUNT(*) FROM gold.fact_sales_order_line WHERE CostSource <> 'ProductCostHistory') AS BIGINT)\nUNION ALL SELECT 14, 'Quarantined order headers', 'Warning',\n       CAST((SELECT COUNT(*) FROM silver_quarantine.sales_order_header) AS BIGINT)\nUNION ALL SELECT 15, 'Quarantined order lines', 'Warning',\n       CAST((SELECT COUNT(*) FROM silver_quarantine.sales_order_detail) AS BIGINT)\nUNION ALL SELECT 16, 'Row conservation: bronze order headers vs silver + quarantine', 'Error',\n       CAST((SELECT COUNT(DISTINCT SalesOrderID) FROM bronze.salesorderheader)\n          - (SELECT COUNT(*) FROM silver.sales_order_header)\n          - (SELECT COUNT(*) FROM silver_quarantine.sales_order_header) AS BIGINT)\nUNION ALL SELECT 17, 'Row conservation: bronze order lines vs silver + quarantine', 'Error',\n       CAST((SELECT COUNT(*) FROM (SELECT DISTINCT SalesOrderID, SalesOrderDetailID FROM bronze.salesorderdetail) x)\n          - (SELECT COUNT(*) FROM silver.sales_order_detail)\n          - (SELECT COUNT(*) FROM silver_quarantine.sales_order_detail) AS BIGINT)\n"

# %%  CELL 7 (md)
# ## Headline KPIs

# %%  CELL 8 (code)
EXPECTED_LINES = 121317
EXPECTED_ORDERS = 31465
EXPECTED_REVENUE = 109846381.40

kpi = spark.sql(f"""
    SELECT COUNT(*) AS line_count,
           COUNT(DISTINCT SalesOrderID) AS order_count,
           CAST(SUM(LineRevenue) AS DECIMAL(19, 6)) AS revenue
    FROM {gold_name('fact_sales_order_line')}
""").collect()[0]  # noqa: F821

hdr = spark.sql(f"""
    SELECT COUNT(*) AS order_count,
           CAST(SUM(HeaderSubTotal) AS DECIMAL(19, 6)) AS header_subtotal,
           CAST(SUM(LineSum) AS DECIMAL(19, 6)) AS line_sum
    FROM {gold_name('fact_order_header')}
""").collect()[0]  # noqa: F821

lines_n = int(kpi["line_count"])
orders_n = int(kpi["order_count"])
revenue = float(kpi["revenue"])
print("HEADLINE KPIs")
print(f"  fact lines           {lines_n:,}")
print(f"  orders               {orders_n:,}")
print(f"  revenue              {revenue:,.6f}    ({revenue:,.2f} rounded)")
print(f"  header SubTotal sum  {float(hdr['header_subtotal']):,.4f}")
print(f"  header line-sum      {float(hdr['line_sum']):,.4f}")
print()
print("Comparison to the AdventureWorks2025 reference copy:")
print(f"  lines  {lines_n:,}  expected {EXPECTED_LINES:,}   {'MATCH' if lines_n == EXPECTED_LINES else 'DIFFERENT'}")
print(f"  orders {orders_n:,}  expected {EXPECTED_ORDERS:,}    {'MATCH' if orders_n == EXPECTED_ORDERS else 'DIFFERENT'}")
rev_ok = abs(revenue - EXPECTED_REVENUE) < 0.05
print(f"  revenue {revenue:,.2f}  expected {EXPECTED_REVENUE:,.2f}   {'MATCH (within 5 cents)' if rev_ok else 'DIFFERENT'}")

# %%  CELL 9 (md)
# ## 17 data-quality checks

# %%  CELL 10 (code)
# Recompute (does not depend on NB_Gold having already written dq_results).
dq = spark.sql(qualify_sql(DQ_SQL))  # noqa: F821
save_delta(dq, gold_name("dq_results"))
results = [r.asDict() for r in load_table(gold_name("dq_results")).orderBy("check_id").collect()]
print(format_report(results))
verdict = evaluate_dq(results)
print()
print(f"GATE: {len(verdict['errors'])} blocking error(s), {len(verdict['warnings'])} warning(s)")
if verdict["warnings"]:
    for w in verdict["warnings"]:
        print(f"  warning {w['check_id']}: {w['check_name']} ({w['failed_rows']:,} rows)")
if verdict["errors"]:
    raise DataQualityError(
        f"{len(verdict['errors'])} blocking data-quality check(s) failed: "
        + "; ".join(e["check_name"] for e in verdict["errors"])
    )

exit_notebook(
    f"dq ok batch={BATCH_ID} lines={lines_n} orders={orders_n} revenue={revenue:.2f} "
    f"warnings={len(verdict['warnings'])}"
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
