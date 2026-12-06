# AdventureWorks medallion for Microsoft Fabric

Paste-ready Fabric notebooks that run the same bronze → silver → gold logic as the Azure DevOps / Databricks package, against three lakehouses in workspace `AW-Medallion-Dev`.

**Start here:** [FABRIC_SETUP.md](FABRIC_SETUP.md) (Word copy: `FABRIC_SETUP.docx`).

## Bronze naming (required)

Copy activity sink names must be `{schema}_{table}` in lowercase. Example: `Sales.SalesOrderHeader` → `sales_salesorderheader`. Full list in `pipeline/copy_tables.json` and in FABRIC_SETUP.md.

## Layout

| Path | What |
|---|---|
| `notebooks/*.ipynb` | Import these in Fabric (**Import notebook**) |
| `paste/*.py` | Same notebooks as cell-by-cell paste files (`# %%  CELL N`) |
| `pipeline/copy_tables.json` | ForEach items for `PL_Bronze_Ingest` |
| `pipeline/semantic_model_relationships.json` | Direct Lake relationships and sample measures |
| `sql/silver`, `sql/gold` | The Spark SQL the notebooks embed and run (same text as the Databricks package) |
| `tools/validate_fabric.py` | Local checks (nbformat, compile, DuckDB counts) |
| `docs/validation_results.txt` | Output of the local DuckDB run |

Notebooks are plain PySpark: a parameters cell (no `dbutils.widgets`), lakehouse table names (`spark.read.table("LH_Bronze.sales_salesorderheader")` and `saveAsTable` into `LH_Silver` / `LH_Gold`), and no secret scopes. SQL Server is read only by the Copy activity through the on-prem gateway.
