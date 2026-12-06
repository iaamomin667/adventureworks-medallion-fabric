# AdventureWorks CSV files (15 OLTP tables)

UTF-8 (no BOM), comma-delimited CSVs with a header row, ready to upload to a Fabric Lakehouse **Files** folder or Azure Data Lake Storage Gen2. You do not need a SQL Server connection.

Source: [Microsoft's official AdventureWorks OLTP install script](https://github.com/microsoft/sql-server-samples/releases/download/adventureworks/AdventureWorks-oltp-install-script.zip) (current sample, dates through 2025). Column names and order follow the `CREATE TABLE` statements in `instawdb.sql`, including computed columns that are stored in the official data files (`SalesOrderNumber`, `TotalDue`, `LineTotal`, `AccountNumber`).

NULLs are empty fields. Dates are ISO `yyyy-MM-dd HH:mm:ss`, with fractional seconds kept when they are not zero (for example `2025-09-11 11:15:07.263`). Fields that contain commas are quoted.

## Files and row counts

| File | SQL table | Rows | Notes |
|---|---|---:|---|
| `sales_salesorderheader.csv` | Sales.SalesOrderHeader | 31,465 | Includes computed `SalesOrderNumber`, `TotalDue` |
| `sales_salesorderdetail.csv` | Sales.SalesOrderDetail | 121,317 | Includes computed `LineTotal` |
| `sales_customer.csv` | Sales.Customer | 19,820 | Includes computed `AccountNumber`. Official current sample has 19,820 rows (some older docs say 19,819) |
| `sales_salesterritory.csv` | Sales.SalesTerritory | 10 | |
| `sales_salesperson.csv` | Sales.SalesPerson | 17 | |
| `person_person.csv` | Person.Person | 19,972 | XML columns dropped (see below) |
| `production_product.csv` | Production.Product | 504 | Trailing spaces stripped from nchar codes (`ProductLine` is `S`, not `S `) |
| `production_productsubcategory.csv` | Production.ProductSubcategory | 37 | |
| `production_productcategory.csv` | Production.ProductCategory | 4 | |
| `sales_specialoffer.csv` | Sales.SpecialOffer | 16 | Extra to the original 12-table Fabric notebook list |
| `purchasing_shipmethod.csv` | Purchasing.ShipMethod | 5 | Extra to the original 12-table Fabric notebook list |
| `person_address.csv` | Person.Address | 19,614 | Geography column dropped (see below) |
| `sales_store.csv` | Sales.Store | 701 | XML column dropped (see below) |
| `sales_salesterritoryhistory.csv` | Sales.SalesTerritoryHistory | 17 | |
| `production_productcosthistory.csv` | Production.ProductCostHistory | 395 | |

These names match the Bronze table names the Fabric notebooks expect: `lower(schema + '_' + table)`.

## Columns dropped (they break Delta)

- **Person.Person:** `AdditionalContactInfo` (XML, 10 rows had values) and `Demographics` (XML, all 19,972 rows). Kept: `BusinessEntityID`, `PersonType`, `NameStyle`, `Title`, `FirstName`, `MiddleName`, `LastName`, `Suffix`, `EmailPromotion`, `rowguid`, `ModifiedDate`.
- **Sales.Store:** `Demographics` (XML, all 701 rows). Kept: `BusinessEntityID`, `Name`, `SalesPersonID`, `rowguid`, `ModifiedDate`.
- **Person.Address:** `SpatialLocation` (geography, stored as hex). Kept: `AddressID`, `AddressLine1`, `AddressLine2`, `City`, `StateProvinceID`, `PostalCode`, `rowguid`, `ModifiedDate`.

No other XML, geography, or similarly unsupported types appear in these 15 tables.

## Upload to Fabric Lakehouse Files

1. Open lakehouse `LH_Bronze` (or any lakehouse).
2. In **Files**, create a folder named `adventureworks`.
3. Upload all 15 `.csv` files into `Files/adventureworks`.

## Load into Bronze tables from a notebook

Paste this into a Fabric, Databricks, or Synapse notebook attached to that lakehouse. It creates the same Bronze table names the medallion notebooks use (`sales_salesorderheader`, and so on). If your lakehouse is not schema-enabled, change `dbo.` to just the table name.

```python
files = [
    "sales_salesorderheader",
    "sales_salesorderdetail",
    "sales_customer",
    "sales_salesterritory",
    "sales_salesperson",
    "person_person",
    "production_product",
    "production_productsubcategory",
    "production_productcategory",
    "sales_specialoffer",
    "purchasing_shipmethod",
    "person_address",
    "sales_store",
    "sales_salesterritoryhistory",
    "production_productcosthistory",
]

for name in files:
    (
        spark.read.option("header", True).option("inferSchema", True)
        .csv(f"Files/adventureworks/{name}.csv")
        .write.mode("overwrite")
        .saveAsTable(f"dbo.{name}")
    )
    print(name, "loaded")
```

In Azure Databricks or Synapse, point the path at your ADLS folder instead, for example `abfss://bronze@<storage>.dfs.core.windows.net/adventureworks/{name}.csv`.

**Note:** `Production.Product.DiscontinuedDate` is empty in the official sample, so `inferSchema` types it as a string. Cast it if you need a timestamp:

```python
from pyspark.sql.functions import to_timestamp
df = df.withColumn("DiscontinuedDate", to_timestamp("DiscontinuedDate"))
```

## Load with Azure Data Factory (or a Fabric pipeline Copy activity)

1. Linked service: Azure Data Lake Storage Gen2 (or the Lakehouse Files connection in Fabric).
2. Dataset type: **DelimitedText** (not Parquet, not HTTP).
3. Column delimiter: comma (`,`).
4. Row delimiter: default (`\n` or `\r\n`).
5. Encoding: UTF-8.
6. Tick **First row as header**.
7. Quote character: `"`.
8. NULL / empty: treat empty string as null if you want.
9. File path example: container `bronze`, folder `adventureworks`, file `sales_salesorderheader.csv` (or a wildcard `*.csv` inside a ForEach).
10. Sink: a lakehouse table or a Parquet folder named with the Bronze name above. Prefer **Overwrite** for a first full load.

These files are a full snapshot, not an incremental watermark extract. After they are in Bronze, your existing Silver MERGE / overwrite notebooks can run as usual.
