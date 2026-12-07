# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# CELL ********************

# NB_Bronze_Audit — paste-ready Fabric notebook
# Paste one CELL block at a time into a new Fabric notebook (PySpark).
# Or paste the whole file and split at the '# %%' lines.
# In Fabric, mark the parameters cell: cell '...' menu -> Toggle parameter cell.
# Attach the lakehouses listed in the first markdown cell before you run.

# %%  CELL 1 (md)
# # NB_Bronze_Audit (optional)
#
# Run this **after** `PL_Bronze_Ingest` has copied the 12 AdventureWorks tables into `LH_Bronze`.
#
# It does two things:
#
# 1. **Verifies** that every expected bronze table landed, and prints a row-count report.
# 2. **Adds audit columns** if the Copy activity did not: `_source_system`, `_source_table`, `_batch_id`, `_ingested_at`.
#    Silver needs `_ingested_at` for dedup. If the columns already exist, only rows where `_ingested_at` is null are stamped (so an incremental append is safe).
#
# **Attach lakehouses before you run:** default = `LH_Bronze`.
#
# **Bronze naming convention (required):** `{schema}_{table}` in lowercase.
# Example: `Sales.SalesOrderHeader` → `sales_salesorderheader`. The full list is in the next cells and in `pipeline/copy_tables.json`.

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
use_three_part_names = "true"        # "true" -> `AW-Medallion-Fabric`.`LH_Bronze`.`sales_customer`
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

# %%  CELL 5 (md)
# ## Check each bronze table and add audit columns
#
# The cell below fails the notebook if any expected table is missing — fix the Copy activity sink names before running silver.

# %%  CELL 6 (code)
summary = []
missing = []
for r in BRONZE_TABLES:
    name = bronze_name(r["fabric_name"])
    if not table_exists(name):
        missing.append(name)
        print(f"MISSING  {name}   (expected copy of {r['schema']}.{r['table']})")
        continue
    df = load_table(name)
    cols = set(c.lower() for c in df.columns)
    added = False
    if "_ingested_at" not in cols:
        df = (df.withColumn("_source_system", F.lit(source_system))
                .withColumn("_source_table", F.lit(r["table"]))
                .withColumn("_batch_id", F.lit(BATCH_ID))
                .withColumn("_ingested_at", F.current_timestamp()))
        added = True
    else:  
        df = df.select("*", *[F.lit(None).cast("timestamp" if c == "_ingested_at" else "string").alias(c) for c in AUDIT_COLUMNS if c.lower() not in cols])    
        # Incremental-safe: stamp only rows the Copy activity just appended (audit cols null).
        needs = F.col("_ingested_at").isNull()
        df = (df.withColumn("_source_system", F.when(needs, F.lit(source_system)).otherwise(F.col("_source_system")))
                .withColumn("_source_table", F.when(needs, F.lit(r["table"])).otherwise(F.col("_source_table")))
                .withColumn("_batch_id", F.when(needs, F.lit(BATCH_ID)).otherwise(F.col("_batch_id")))
                .withColumn("_ingested_at", F.when(needs, F.current_timestamp()).otherwise(F.col("_ingested_at"))))
        if df.filter(F.col("_batch_id") == BATCH_ID).limit(1).count():
            added = True
    if added:
        save_delta(df, name)
        df = load_table(name)
    n = df.count()
    summary.append((r["fabric_name"], n, added))
    print(f"OK  {name}: {n:,} rows  audit_updated={added}")
print()
print(f"{'table':<40} {'rows':>12}  audit")
for name, n, added in summary:
    print(f"{name:<40} {n:>12,}  {'updated' if added else 'already present'}")
if missing:
    raise RuntimeError(
        "Bronze tables missing (check Copy activity sink names against pipeline/copy_tables.json): "
        + ", ".join(missing)
    )
exit_notebook(f"bronze audit ok batch={BATCH_ID} tables={len(summary)} rows={sum(s[1] for s in summary)}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
