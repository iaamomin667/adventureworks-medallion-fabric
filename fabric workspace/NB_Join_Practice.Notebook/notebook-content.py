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
# META           "id": "036dc2cb-f88e-4e52-8def-6a4c86480038"
# META         },
# META         {
# META           "id": "b7604124-4483-4183-a0b3-2d2fc3dd133e"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

ws = "`AW-Medallion-Fabric`"
s  = f"{ws}.`LH_Silver`.`dbo`"
g  = f"{ws}.`LH_Gold`.`dbo`"

df = spark.sql(f"""
    SELECT  d.SalesOrderID,
            d.SalesOrderDetailID,
            CAST(h.OrderDateTime AS DATE)  AS OrderDate,
            h.CustomerID,
            p.ProductName,
            COALESCE(c.CategoryName, 'Uncategorized')     AS Category,
            COALESCE(sc.SubcategoryName, 'Uncategorized') AS Subcategory,
            d.OrderQty,
            d.LineTotal
    FROM {s}.sales_order_detail        AS d
    JOIN {s}.sales_order_header        AS h  ON h.SalesOrderID = d.SalesOrderID
    JOIN {s}.product                   AS p  ON p.ProductID    = d.ProductID
    LEFT JOIN {s}.product_subcategory  AS sc ON sc.ProductSubcategoryID = p.ProductSubcategoryID
    LEFT JOIN {s}.product_category     AS c  ON c.ProductCategoryID    = sc.ProductCategoryID
""")

df.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
  .saveAsTable(f"{g}.sales_by_product")

print(df.count(), "rows saved")
display(df.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

d  = spark.read.table(f"{s}.sales_order_detail")
h  = spark.read.table(f"{s}.sales_order_header")
p  = spark.read.table(f"{s}.product")

df2 = (d.join(h, "SalesOrderID", "inner")
        .join(p, "ProductID", "inner")
        .select("SalesOrderID", "SalesOrderDetailID", "OrderDateTime", "ProductName", "OrderQty", "LineTotal"))

df2.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
   .saveAsTable(f"{g}.sales_by_product_pyspark")
display(df2.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
