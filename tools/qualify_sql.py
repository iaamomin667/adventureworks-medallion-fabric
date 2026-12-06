"""Bronze naming convention and Spark-SQL rewrite for Fabric lakehouses.

Naming convention (MUST use this in the Copy activity sink table name)
--------------------------------------------------------------------
  {source_schema}_{source_table}  all lowercase, no brackets, no spaces.

  Sales.SalesOrderHeader          ->  sales_salesorderheader
  Production.ProductCostHistory   ->  production_productcosthistory
  Person.Person                   ->  person_person

The Spark-SQL files under sql/ still say bronze.salesorderheader, silver.sales_order_header,
gold.fact_sales_order_line (same text the Databricks package uses). qualify_sql() rewrites
those names to LH_Bronze.sales_salesorderheader, LH_Silver.sales_order_header, etc. before
spark.sql() runs. Quarantine tables live in LH_Silver as quarantine_<entity>.
"""
from __future__ import annotations

import re
from typing import Iterable, List, Optional, Sequence, Tuple

# spark_name is what the SQL files use after "bronze."
# fabric_name is the lakehouse table the Copy activity must create in LH_Bronze.
BRONZE_TABLES: List[dict] = [
    {"spark_name": "salesorderheader", "fabric_name": "sales_salesorderheader",
     "schema": "Sales", "table": "SalesOrderHeader",
     "pk": ["SalesOrderID"], "watermark": "ModifiedDate"},
    {"spark_name": "salesorderdetail", "fabric_name": "sales_salesorderdetail",
     "schema": "Sales", "table": "SalesOrderDetail",
     "pk": ["SalesOrderID", "SalesOrderDetailID"], "watermark": "ModifiedDate"},
    {"spark_name": "customer", "fabric_name": "sales_customer",
     "schema": "Sales", "table": "Customer",
     "pk": ["CustomerID"], "watermark": "ModifiedDate"},
    {"spark_name": "person", "fabric_name": "person_person",
     "schema": "Person", "table": "Person",
     "pk": ["BusinessEntityID"], "watermark": "ModifiedDate"},
    {"spark_name": "store", "fabric_name": "sales_store",
     "schema": "Sales", "table": "Store",
     "pk": ["BusinessEntityID"], "watermark": "ModifiedDate"},
    {"spark_name": "product", "fabric_name": "production_product",
     "schema": "Production", "table": "Product",
     "pk": ["ProductID"], "watermark": "ModifiedDate"},
    {"spark_name": "productsubcategory", "fabric_name": "production_productsubcategory",
     "schema": "Production", "table": "ProductSubcategory",
     "pk": ["ProductSubcategoryID"], "watermark": "ModifiedDate"},
    {"spark_name": "productcategory", "fabric_name": "production_productcategory",
     "schema": "Production", "table": "ProductCategory",
     "pk": ["ProductCategoryID"], "watermark": "ModifiedDate"},
    {"spark_name": "salesterritory", "fabric_name": "sales_salesterritory",
     "schema": "Sales", "table": "SalesTerritory",
     "pk": ["TerritoryID"], "watermark": "ModifiedDate"},
    {"spark_name": "salesperson", "fabric_name": "sales_salesperson",
     "schema": "Sales", "table": "SalesPerson",
     "pk": ["BusinessEntityID"], "watermark": "ModifiedDate"},
    {"spark_name": "salesterritoryhistory", "fabric_name": "sales_salesterritoryhistory",
     "schema": "Sales", "table": "SalesTerritoryHistory",
     "pk": ["BusinessEntityID", "StartDate"], "watermark": "ModifiedDate"},
    {"spark_name": "productcosthistory", "fabric_name": "production_productcosthistory",
     "schema": "Production", "table": "ProductCostHistory",
     "pk": ["ProductID", "StartDate"], "watermark": "ModifiedDate"},
]

SILVER_ENTITIES: Sequence[str] = (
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
    "salesperson_territory_scd2",
)

GOLD_TABLES: Sequence[str] = (
    "dim_territory",
    "dim_salesperson",
    "dim_salesperson_scd2",
    "dim_customer",
    "dim_product",
    "dim_date",
    "fact_sales_order_line",
    "fact_order_header",
    "dq_results",
)

SOURCE_SYSTEM = "AdventureWorks2025"
AUDIT_COLUMNS = ("_source_system", "_source_table", "_batch_id", "_ingested_at")


def qname(lakehouse: str, table: str, schema: str = "") -> str:
    """Two-part (LH_Bronze.sales_customer) or three-part when the lakehouse uses a schema (dbo)."""
    schema = (schema or "").strip()
    if schema:
        return f"{lakehouse}.{schema}.{table}"
    return f"{lakehouse}.{table}"


def replacements(lh_bronze: str, lh_silver: str, lh_gold: str,
                 bronze_schema: str = "", silver_schema: str = "", gold_schema: str = "") -> List[Tuple[str, str]]:
    """Longest Spark identifiers first so bronze.product does not eat bronze.productcategory."""
    pairs: List[Tuple[str, str]] = []
    for entity in SILVER_ENTITIES:
        pairs.append((f"silver_quarantine.{entity}",
                      qname(lh_silver, f"quarantine_{entity}", silver_schema)))
    for entity in SILVER_ENTITIES:
        pairs.append((f"silver.{entity}", qname(lh_silver, entity, silver_schema)))
    for table in GOLD_TABLES:
        pairs.append((f"gold.{table}", qname(lh_gold, table, gold_schema)))
    for row in sorted(BRONZE_TABLES, key=lambda r: -len(r["spark_name"])):
        pairs.append((f"bronze.{row['spark_name']}",
                      qname(lh_bronze, row["fabric_name"], bronze_schema)))
    return pairs


def qualify_sql(sql: str, lh_bronze: str = "LH_Bronze", lh_silver: str = "LH_Silver",
                lh_gold: str = "LH_Gold", bronze_schema: str = "",
                silver_schema: str = "", gold_schema: str = "") -> str:
    out = sql
    for old, new in replacements(lh_bronze, lh_silver, lh_gold,
                                 bronze_schema, silver_schema, gold_schema):
        out = re.sub(r"\b" + re.escape(old) + r"\b", new, out)
    return out


def leftover_catalog_refs(sql: str) -> List[str]:
    """Spark catalog names still present after a rewrite (ignores SQL comments)."""
    stripped = "\n".join(
        line.split("--", 1)[0] for line in sql.splitlines()
    )
    return re.findall(r"\b(?:bronze|silver_quarantine|silver|gold)\.[A-Za-z0-9_]+", stripped)


def copy_activity_items(sink_lakehouse: str = "LH_Bronze") -> list:
    return [
        {
            "sourceSchema": r["schema"],
            "sourceTable": r["table"],
            "sinkLakehouse": sink_lakehouse,
            "sinkTable": r["fabric_name"],
            "watermarkColumn": r["watermark"],
            "primaryKey": r["pk"],
        }
        for r in BRONZE_TABLES
    ]
