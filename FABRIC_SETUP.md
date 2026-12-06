# Fabric setup: AdventureWorks medallion, step by step

This guide assumes you already have a Microsoft Fabric trial or capacity, and an on-premises data gateway that can see the SQL Server instance `Kadiwal\SQLEXPRESS`.

Menu names in Fabric change a little over time. If a button is not exactly where I say, look for the same word nearby.

## What you are building

```
Kadiwal\SQLEXPRESS  (AdventureWorks2025, 12 tables)
        |  on-prem gateway, Copy activity
        v
   LH_Bronze   -- NB_Bronze_Audit (optional) -->  LH_Silver  -->  LH_Gold
                                                          |            |
                                                     NB_Silver      NB_Gold
                                                                   NB_DQ_Checks
                                                                        |
                                                              Direct Lake semantic model
```

A pipeline `PL_Medallion_Master` runs them in that order.

## Bronze table names you must use

The Copy activity has to land each table in `LH_Bronze` with this exact name:

**`{schema}_{table}` in lowercase, no brackets, no spaces.**

| SQL Server source | Lakehouse table (sink) |
|---|---|
| Sales.SalesOrderHeader | `sales_salesorderheader` |
| Sales.SalesOrderDetail | `sales_salesorderdetail` |
| Sales.Customer | `sales_customer` |
| Person.Person | `person_person` |
| Sales.Store | `sales_store` |
| Production.Product | `production_product` |
| Production.ProductSubcategory | `production_productsubcategory` |
| Production.ProductCategory | `production_productcategory` |
| Sales.SalesTerritory | `sales_salesterritory` |
| Sales.SalesPerson | `sales_salesperson` |
| Sales.SalesTerritoryHistory | `sales_salesterritoryhistory` |
| Production.ProductCostHistory | `production_productcosthistory` |

The same list is in `pipeline/copy_tables.json` (this is what you paste into the ForEach). If a name is even slightly different, `NB_Bronze_Audit` will fail with a "MISSING" line and silver will not find the table.

Silver tables go into `LH_Silver` as `sales_order_header`, `sales_order_detail`, and so on. Bad rows go to `quarantine_sales_order_header`, etc. Gold tables go into `LH_Gold` as `dim_*`, `fact_*`, and `dq_results`.

---

## Part 1. Workspace and lakehouses

### Step 1. Create the workspace
1. Open [Microsoft Fabric](https://app.fabric.microsoft.com) and sign in.
2. Left nav → **Workspaces** → **New workspace**.
3. Name: `AW-Medallion-Dev`. License / capacity: your Fabric trial or a capacity you can use. **Apply**.

### Step 2. Create the three lakehouses
1. In the workspace, **+ New** → **Lakehouse** (if you see "Lakehouse (new)", pick that).
2. Name: `LH_Bronze` → **Create**. Repeat for `LH_Silver` and `LH_Gold`.
3. You should now see all three in the workspace item list.
4. Schema note: newer lakehouses may be schema-enabled and put tables in `dbo`. If a notebook later cannot find `LH_Bronze.sales_salesorderheader`, open the parameters cell and set `bronze_schema` (and the silver/gold ones) to `dbo`.

---

## Part 2. Copy the 12 tables into LH_Bronze

### Step 3. A connection to SQL Server through the gateway
1. Open the Fabric settings (the gear) → **Manage connections and gateways** (wording may be "Data connections").
2. **+ New** → a SQL Server connection.
3. Server: `Kadiwal\SQLEXPRESS`. Database: `AdventureWorks2025`. Authentication: the Windows or SQL login that can read those 12 tables. Gateway: the on-premises gateway that can see that instance.
4. Test the connection, then **Create**. Remember the connection name.

### Step 4. Pipeline PL_Bronze_Ingest
1. In the workspace, **+ New** → **Data pipeline**. Name: `PL_Bronze_Ingest`.
2. Open the pipeline **Parameters** tab. Add a parameter:
   - Name: `tables`
   - Type: **Array**
   - Default value: paste the `items` array from `pipeline/copy_tables.json` (the `[ {...}, {...} ]` list, not the whole file).
3. On the canvas, add a **ForEach** activity. Settings → Items: `@pipeline().parameters.tables`. Tick **Sequential** off (they can copy in parallel).
4. Click the ForEach box → **Activities** (or double-click to open the inner canvas). Add a **Copy data** activity.
5. **Source** tab:
   - Connection: the SQL Server connection from step 3.
   - Use query or table: **Table**.
   - Table: `@concat(item().sourceSchema, '.', item().sourceTable)` — or set Schema = `@item().sourceSchema` and Table = `@item().sourceTable` if you see separate boxes.
6. **Destination** (sink) tab:
   - Workspace: `AW-Medallion-Dev`. Lakehouse: `LH_Bronze`.
   - Root / item: **Tables**.
   - Table name: `@item().sinkTable`  ← this is how the naming convention is applied.
   - If asked for a schema, use `dbo` (or leave default).
   - Table action: **Overwrite** (full load; easiest first run). Mapping: **Auto map** / allow schema drift.
7. **Home** → **Save** → **Run**. When it finishes, open `LH_Bronze` → **Tables**. You should see the 12 names from the table above, and `sales_salesorderdetail` should be around 121,317 rows, `sales_salesorderheader` around 31,465.

Incremental loads later: switch the Copy activity to incremental on `watermarkColumn` (`ModifiedDate`) and keep the same sink names. `NB_Bronze_Audit` only stamps rows whose `_ingested_at` is null, so a later append is safe.

---

## Part 3. Import and attach the notebooks

You have two equivalent copies of each notebook:

- `notebooks/*.ipynb` — use **Import** (preferred).
- `paste/*.py` — use if Import is not available: new notebook, paste one `# %%  CELL …` block per cell (or paste the whole file and split on those lines). Mark the parameters cell: **...** menu → **Toggle parameter cell**.

### Step 5. Import the .ipynb files
1. In the workspace, **+ New** (or the workspace **Upload** / **Import** button) → **Import** → **Notebook** → **From this computer**.
2. Upload `NB_Bronze_Audit.ipynb`, `NB_Silver.ipynb`, `NB_Gold.ipynb`, `NB_DQ_Checks.ipynb`.
3. If you only see "New notebook", create a blank PySpark notebook, then **File → Import** / **Upload** and pick the `.ipynb`.

### Step 6. Attach the lakehouses
Open each notebook. In the **Explorer** on the left, use **Add lakehouse** (lakehouse icon):

| Notebook | Default lakehouse (the one it writes to) | Also attach |
|---|---|---|
| NB_Bronze_Audit | LH_Bronze | — |
| NB_Silver | LH_Silver | LH_Bronze |
| NB_Gold | LH_Gold | LH_Silver and LH_Bronze |
| NB_DQ_Checks | LH_Gold | LH_Silver and LH_Bronze |

Set the default by attaching it first, or use the "Set as default" action on the lakehouse.

### Step 7. Confirm the parameters cell
Open the first code cell (the one that sets `lh_bronze = "LH_Bronze"` and so on). Click the cell **...** menu → **Toggle parameter cell** if it is not already a parameter cell (a "Parameters" badge appears). Leave the names as they are unless your lakehouses are named differently.

### Step 8. First run, one notebook at a time
Run them in order, waiting for each to finish: **NB_Bronze_Audit** → **NB_Silver** → **NB_Gold** → **NB_DQ_Checks**.

`NB_DQ_Checks` should print something like:

```
  fact lines           121,317
  orders               31,465
  revenue              109,846,381.399888    (109,846,381.40 rounded)
  lines  ... MATCH
  orders ... MATCH
  revenue ... MATCH (within 5 cents)
GATE: 0 blocking error(s), 1 warning(s)
```

The warning is expected: 64 order lines have no matching cost period and fall back to `Product.StandardCost`. Error checks should all be 0. If Audit says a table is MISSING, fix the Copy sink name and rerun the Copy, then Audit.

---

## Part 4. The master pipeline

### Step 9. Build PL_Medallion_Master
1. **+ New** → **Data pipeline**. Name: `PL_Medallion_Master`.
2. Add activities, top to bottom, and connect the on-success (green) output of each to the next:

   1. **Invoke pipeline** → `PL_Bronze_Ingest` (the `tables` parameter is already the default on that pipeline).
   2. **Notebook** → `NB_Bronze_Audit` (optional but recommended).
   3. **Notebook** → `NB_Silver`.
   4. **Notebook** → `NB_Gold`.
   5. **Notebook** → `NB_DQ_Checks`.

3. For each Notebook activity, you can leave the parameters at their defaults, or set `batch_id` to `@pipeline().RunId` so every table in a run shares the same id.
4. **Save**. **Run** once and confirm every activity is green and `NB_DQ_Checks` output shows the headline numbers above.
5. (Optional) Add a **Schedule** (for example daily at 02:00) once you trust the run.

There are no secrets in the notebooks. The SQL Server password lives only on the Fabric connection / gateway.

---

## Part 5. Direct Lake semantic model

### Step 10. Create the model and relationships
1. Open the `LH_Gold` lakehouse → **New semantic model** (or **New Power BI semantic model**). Name it e.g. `AW Sales Direct Lake`.
2. Include these tables: `dim_date`, `dim_customer`, `dim_product`, `dim_salesperson`, `dim_salesperson_scd2`, `dim_territory`, `fact_sales_order_line`, `fact_order_header`. You can skip `dq_results` in the model (it is a pipeline report, not a star-schema table).
3. Open the model in **Open data model** / Power BI / **Model view**.
4. Mark `dim_date` as the **date table**, using the `Date` column.
5. Create these relationships (many-to-one, single cross-filter from the dimension toward the fact). The full list with DAX measures is in `pipeline/semantic_model_relationships.json`.

   - `fact_sales_order_line[OrderDate]` → `dim_date[Date]`
   - `fact_sales_order_line[CustomerKey]` → `dim_customer[CustomerKey]`
   - `fact_sales_order_line[ProductKey]` → `dim_product[ProductKey]`
   - `fact_sales_order_line[SalesPersonKey]` → `dim_salesperson[SalesPersonKey]`
   - `fact_sales_order_line[TerritoryKey]` → `dim_territory[TerritoryKey]`
   - `fact_sales_order_line[SalesPersonVersionKey]` → `dim_salesperson_scd2[SalesPersonVersionKey]` (optional; historical territory)
   - `fact_order_header[OrderDate]` → `dim_date[Date]`
   - `fact_order_header[CustomerKey]` → `dim_customer[CustomerKey]`
   - `fact_order_header[SalesPersonKey]` → `dim_salesperson[SalesPersonKey]`
   - `fact_order_header[TerritoryKey]` → `dim_territory[TerritoryKey]`

6. Create only **one** relationship from each fact to `dim_date`. Do not also relate `OrderDateKey` to `DateKey`, or the model will have two paths.
7. Suggested measures: `Revenue = SUM ( fact_sales_order_line[LineRevenue] )`, `Cost`, `Margin`, `Orders`, `Order Lines` (see the JSON file).
8. Save. Build a report in the workspace against this model. After each pipeline run the Direct Lake model sees the new Delta tables; if a report looks stale, open the model and **Refresh** (Direct Lake refresh is a metadata refresh, not a data import).

---

## Part 6. Git integration (Azure DevOps org AishaMomin, folder /fabric)

### Step 11. Connect the workspace to Azure DevOps
1. In Azure DevOps (organization **AishaMomin**), make sure you have a repository and a `main` branch. Create an empty folder named `fabric` in that repo if it does not exist (you can push a `.gitkeep`).
2. Optional: also commit this package (the paste-ready `.ipynb` files, `sql/`, `FABRIC_SETUP.md`) to a folder named `fabric-src` in the same repo, so you keep the human-editable originals. Fabric Git will write its own item format into `/fabric` and should be treated as the workspace copy.
3. In the Fabric workspace `AW-Medallion-Dev`, click **Workspace settings** → **Git integration** (or **Source control**).
4. Provider: **Azure DevOps**. Sign in if asked. Organization: **AishaMomin**. Pick the project and the repository. Branch: `main`. **Git folder**: `/fabric`. Connect.
5. After connecting, open **Source control** in the workspace. You should see the notebooks, pipelines, lakehouses and the semantic model as pending changes. **Commit** with a message like `Initial Fabric medallion workspace`. That writes Fabric's item folders (`*.Notebook`, `*.DataPipeline`, `*.Lakehouse`, `*.SemanticModel`) into `/fabric` on `main`.
6. From now on: change items in the workspace, then commit; or pull changes someone else committed.

---

## Part 7. Deployment pipeline (Dev → Test → Prod)

### Step 12. Test and Prod workspaces, then the pipeline
1. Create two more workspaces the same way as step 1: `AW-Medallion-Test` and `AW-Medallion-Prod` (same capacity or another one you can use). You do **not** have to pre-create the lakehouses; a deployment will bring them across.
2. In Fabric, open **Deployment pipelines** (workloads / Power BI deployment pipelines) → **Create pipeline**. Name it e.g. `AW-Medallion`.
3. Add three stages: Development, Test, Production. Assign `AW-Medallion-Dev`, `AW-Medallion-Test`, `AW-Medallion-Prod` respectively.
4. In the Development stage you should see the lakehouses, notebooks, pipelines and the semantic model. Click **Deploy** to Test. Review the items and deploy. Repeat Test → Production when you are ready.
5. After the first deploy to a stage, click **Deployment rules** (or the lightning / rules icon) for that stage:
   - The SQL Server connection may need to be rebound if Test/Prod should not use the same server. For a first demo it can stay pointed at `Kadiwal\SQLEXPRESS`.
   - Keep the lakehouse names `LH_Bronze`, `LH_Silver`, `LH_Gold` in every workspace so the notebook parameters do not need to change.
6. In Test (and Prod), run `PL_Medallion_Master` once (or deploy data by running the pipeline rather than expecting the lakehouse data to copy automatically — deployment moves the item definitions; the data is loaded by the pipeline).
7. Open the semantic model in the target workspace and refresh it if the report is empty.

---

## Troubleshooting

| Symptom | What to check |
|---|---|
| Audit: MISSING table | Sink name does not match the table above. Rename or rerun Copy with `@item().sinkTable`. |
| `Table or view not found` in silver/gold | Lakehouse not attached, or schema-enabled lakehouse: set `bronze_schema` / `silver_schema` / `gold_schema` to `dbo`. Or set `use_three_part_names` to `"true"`. |
| Silver fails on `_ingested_at` | Run `NB_Bronze_Audit` after Copy so the audit columns exist. |
| KPI numbers differ from 121,317 / 31,465 / 109,846,381.40 | Confirm the source is AdventureWorks2025 and all 12 tables loaded in full (not a filtered copy). |
| Copy cannot reach SQL Server | Gateway running, server name exactly `Kadiwal\SQLEXPRESS`, connection test succeeds. |
| Notebook activity fails in the pipeline | Open the activity output / run of the notebook; the error (missing table, DQ gate) is in the notebook log. |
| Direct Lake report is empty after a run | Metadata-refresh the semantic model. Confirm the gold tables have rows in `LH_Gold`. |

## What was validated on a local machine (not in Fabric)

The silver and gold SQL, after rewriting names to `LH_Bronze.*` / `LH_Silver.*` / `LH_Gold.*`, was run in DuckDB against a copy of AdventureWorks2025 and produced 121,317 lines, 31,465 orders, and revenue 109,846,381.399888 (≈ .40). The `.ipynb` files were checked with nbformat; the `.py` paste files compile. See `docs/validation_results.txt`.

**Not run in Microsoft Fabric:** the workspace, lakehouses, on-prem gateway, Copy activity, notebook execution on a Fabric Spark session, Delta writes, Direct Lake model, Git sync, and the deployment pipeline. Those steps are for you to do in the product, following this guide.
