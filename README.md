# End-to-End Medallion Lakehouse on Microsoft Fabric

A production-style data platform that loads **AdventureWorks** sales data from an on-premises **SQL Server** through the **on-premises data gateway** into a **Bronze → Silver → Gold** lakehouse on **Microsoft Fabric**. It builds a star schema for **Direct Lake** reporting in Power BI and runs **data-quality gates** along the way. One master pipeline orchestrates everything. It runs **every day at 5:00 AM Central**, retries temporary failures and sends an **email alert** if anything fails. The Fabric workspace is synced to this repo through **Git integration**, so every notebook and pipeline definition is versioned here.

![Microsoft Fabric](https://img.shields.io/badge/Microsoft%20Fabric-0078D4?logo=microsoft&logoColor=white) ![Data Factory pipelines](https://img.shields.io/badge/Data%20Factory%20Pipelines-0078D4) ![PySpark](https://img.shields.io/badge/PySpark-E25A1C?logo=apachespark&logoColor=white) ![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00ADD4) ![OneLake](https://img.shields.io/badge/OneLake-0078D4) ![SQL Server](https://img.shields.io/badge/SQL%20Server-CC2927?logo=microsoftsqlserver&logoColor=white) ![Power BI](https://img.shields.io/badge/Power%20BI%20%2F%20Direct%20Lake-F2C811?logo=powerbi&logoColor=black) ![Git](https://img.shields.io/badge/Git%20integration-F05032?logo=git&logoColor=white)

---

## Architecture

```mermaid
flowchart LR
    SQL[("SQL Server<br/>AdventureWorks2025<br/>15 OLTP tables")] -->|on-premises<br/>data gateway| BR

    subgraph FABRIC["Microsoft Fabric workspace"]
        direction LR
        subgraph BR["LH_Bronze"]
            B["Raw Delta tables<br/>+ audit columns"]
        end
        subgraph SI["LH_Silver"]
            S["Cleansed, typed, deduped<br/>quarantine tables<br/>SCD2 salesperson territory"]
        end
        subgraph GO["LH_Gold"]
            G["Star schema<br/>6 dims · 2 facts<br/>dq_results"]
        end
        SM["Direct Lake<br/>semantic model<br/>'Sql Model'"]
        B --> S --> G --> SM
    end

    SM --> PBI["Power BI reports"]

    subgraph ORCH["PL_AW_Medallion_Master · daily 05:00 Central"]
        direction TB
        I["Invoke PL_Bronze_Ingest<br/>(precheck + ForEach Copy x15)"] --> A["NB_Bronze_Audit"] --> SL["NB_Silver"] --> GL["NB_Gold"] --> Q["QC = NB_DQ_Checks"]
        Q -. "On fail / On skip" .-> E["Email_On_Failure<br/>(Office 365)"]
    end
```

---

## Layers

| Layer | Item(s) | What happens |
|---|---|---|
| **Source** | SQL Server `AdventureWorks2025` | 15 OLTP tables from Sales, Person, Production and Purchasing, reached through the on-premises data gateway |
| **Bronze** | `PL_Bronze_Ingest` → `LH_Bronze` | A `Lookup` precheck (`SELECT 1`) confirms SQL Server is reachable. Then `ForEach1` loops over the table list and `Copy_Table` loads each table into `dbo.<schema>_<table>` (overwrite, schema overwrite). It adds audit lineage columns (`_source_system`, `_ingested_at`, `_batch_id`). `NB_Bronze_Audit` then checks that every expected table landed and prints a row-count report. |
| **Silver** | `NB_Silver` → `LH_Silver` | Uses `TRY_CAST` for safe type conversion, `ROW_NUMBER()` to keep the latest version per key, and status/channel routing. Rows that break a rule get a `quarantine_reason` and go to `quarantine_<entity>`. Builds a **SCD Type 2** history of salesperson territories (`salesperson_territory_scd2`). |
| **Gold** | `NB_Gold` → `LH_Gold` | **Star schema**: dimensions `dim_date`, `dim_territory`, `dim_salesperson`, `dim_salesperson_scd2`, `dim_customer` and `dim_product`; facts `fact_sales_order_line` (one row per order line) and `fact_order_header` (one row per order, reconciling header SubTotal against the sum of line totals). Writes `dq_results`. |
| **QC** | `NB_DQ_Checks` (activity `QC`) | Recomputes 17 data-quality and reconciliation checks and **fails the pipeline** if any Error-severity check has failed rows. |
| **Serving** | `Sql Model` (Direct Lake semantic model) | 11 Direct Lake tables over `LH_Gold`, with the fact-to-dimension relationships and `dim_date` as the date table. |

**Reference numbers** (from `docs/validation_results.txt`): 121,317 order lines, 31,465 orders, revenue ≈ 109,846,381.40.

---

## Orchestration and reliability

Master pipeline `PL_AW_Medallion_Master`:
`Invoke PL_Bronze_Ingest` → `Bronze_Audit` → `Silver` → `Gold` → `QC`, with `Email_On_Failure` hung off QC's **fail** and **skip** outputs.

| Feature | How it's implemented |
|---|---|
| **Fail-fast source precheck** | `Precheck_SQL_Source` (Lookup, `SELECT 1 AS ok`) runs before any copy, so an unreachable SQL Server or gateway fails in minutes instead of after 15 copy attempts. Retry 2 × 120 s, 10 min timeout. |
| **Metadata-driven ingest** | A `tables` parameter lists the 15 source tables. `ForEach1` passes each one to `Copy_Table`, which builds the query, or uses a custom `query` for tables where unsupported columns are excluded. |
| **Retries on transient errors** | `Copy_Table`: retry 2 × 60 s, 1 h timeout. Notebook activities `Bronze_Audit` and `Silver`: retry 2 × 120 s. |
| **No retry on data-quality failures** | `QC` has no retry, because a failed data check fails the same way every time and retrying would only delay the alert. |
| **Failure email for the whole chain** | `Email_On_Failure` (Office 365 Outlook) is connected to QC's **On fail** and **On skip**. If any earlier activity fails, QC is skipped; if QC itself fails, QC fails. Either way the email goes out with the pipeline name and run ID. |
| **Daily schedule** | Runs daily at **05:00 Central Standard Time**. The schedule is stored in Git (`PL_AW_Medallion_Master.DataPipeline/.schedules`). |
| **Idempotent, safe to rerun** | Bronze copies use overwrite with schema overwrite, and every notebook writes with `save_delta(..., mode="overwrite")`. Running the pipeline twice gives the same result, so a rerun from a failed activity is safe. |
| **Version control** | Fabric **Git integration** commits the workspace (lakehouses, notebooks, pipelines, semantic model) into `fabric workspace/`. |

End-to-end test run on 12/7/2026: **Succeeded** in about 11 minutes.

---

## Data quality

- **Quarantine instead of silent drops (Silver):** rows that break a rule are written to `quarantine_<entity>` with a reason, so they can be counted and traced.
- **Bronze → Silver reconciliation:** row-conservation checks confirm that Bronze rows = Silver good rows + quarantine rows.
- **Gold DQ gate:** `NB_Gold` and `NB_DQ_Checks` write **17 checks** to `LH_Gold.dq_results`, each with a severity of Error, Warning or Info. An Error with `failed_rows > 0` raises an exception. That fails the notebook and the pipeline, and triggers the failure email.

| Severity | Examples |
|---|---|
| Error | Orders without lines, lines without a header, header SubTotal ≠ Σ LineTotal, orphan dimension keys (customer, product, territory, salesperson, date, SCD2 version), duplicate order lines, fact vs Silver row count, Bronze vs Silver + quarantine conservation |
| Warning | Order lines with no matching cost period (falls back to `Product.StandardCost`), quarantined headers or lines |
| Info | A deliberate bad-join demo: the extra rows you would get if cost history were joined on `ProductID` only |

Latest result: **0 blocking errors, 1 expected warning** (64 lines with no cost period).

---

## Repository layout

```
.
├── fabric workspace/                     # Fabric Git integration output (the live workspace)
│   ├── LH_Bronze.Lakehouse/  LH_Silver.Lakehouse/  LH_Gold.Lakehouse/
│   ├── PL_Bronze_Ingest.DataPipeline/    # precheck + ForEach Copy of 15 tables
│   ├── PL_AW_Medallion_Master.DataPipeline/  # master orchestration + schedule + failure email
│   ├── NB_Bronze_Audit.Notebook/  NB_Silver.Notebook/  NB_Gold.Notebook/  NB_DQ_Checks.Notebook/
│   ├── NB_Join_Practice.Notebook/        # SQL vs PySpark join practice
│   └── Sql Model.SemanticModel/          # Direct Lake semantic model (TMDL)
├── sql/
│   ├── silver/                           # Spark SQL for Silver entities + SCD2
│   └── gold/                             # Spark SQL for dimensions, facts, dq_results
├── pipeline/
│   ├── copy_tables.json                  # Bronze table mapping (source → sink names)
│   └── semantic_model_relationships.json # Star-schema relationship spec
├── notebooks/                            # Paste-ready .ipynb notebooks
├── paste/                                # Paste-ready .py cell files
├── tools/                                # build_notebooks.py, qualify_sql.py, validate_fabric.py
├── docs/validation_results.txt           # Row counts, KPIs and DQ results
├── *.csv                                 # 15 AdventureWorks source CSVs (CSV-based loading option)
├── FABRIC_SETUP.md / .docx               # Step-by-step Fabric build guide
└── README.md
```

---

## How to reproduce

1. **Workspace:** create a Fabric workspace and three schema-enabled lakehouses: `LH_Bronze`, `LH_Silver`, `LH_Gold` (default schema `dbo`).
2. **Source connection:** install and register the on-premises data gateway on the SQL Server machine, then create a SQL Server connection that uses it.
3. **Get the items:** connect the workspace to this repo with Git integration (**Git folder** `fabric workspace`) and update the workspace from Git. Or import the notebooks from `notebooks/` by hand.
4. **Attach lakehouses** to each notebook: `NB_Bronze_Audit` → Bronze; `NB_Silver` → Silver + Bronze; `NB_Gold` and `NB_DQ_Checks` → Gold + Silver + Bronze.
5. **Run** `PL_AW_Medallion_Master`. Order: Bronze ingest → Bronze_Audit → Silver → Gold → QC.
6. **Schedule** the master pipeline daily at 05:00 Central, and set the Outlook connection on `Email_On_Failure`.
7. **Validate:** compare the QC output with `docs/validation_results.txt`. To validate the SQL locally without Fabric, run `python tools/validate_fabric.py`.

The full walkthrough is in [`FABRIC_SETUP.md`](FABRIC_SETUP.md).

---

## Screenshots

<!-- Replace the placeholders below with real screenshots in docs/images/ -->

| Master pipeline (canvas) | Successful end-to-end run |
|---|---|
| ![Master pipeline](docs/images/master-pipeline.png) | ![Run output](docs/images/run-succeeded.png) |

| Data-quality results | Power BI / Direct Lake model |
|---|---|
| ![QC results](docs/images/qc-results.png) | ![Semantic model](docs/images/semantic-model.png) |

**Screenshots to add to `docs/images/`:**
- `master-pipeline.png`: the master pipeline canvas, showing the chain and the two arrows into `Email_On_Failure`
- `bronze-ingest.png`: `PL_Bronze_Ingest`, showing Precheck → ForEach
- `run-succeeded.png`: the Output tab of the green end-to-end run
- `schedule.png`: the daily 05:00 Central schedule
- `qc-results.png`: the `dq_results` table or the QC notebook output (GATE line)
- `semantic-model.png`: the Direct Lake model relationship view, or a Power BI report page
- `failure-email.png` (optional): the failure email from a deliberate test failure

---

## What I'd do in production

- **Key Vault:** keep gateway and email credentials in Azure Key Vault and reference them through Fabric connections, never in code or config.
- **Deployment pipelines (Dev → Test → Prod):** promote workspace items through stages with deployment rules that rebind the SQL Server connection and lakehouses per environment, with approval before Prod.
- **Fabric Activator alerts:** add event-based alerts on pipeline failures, schedule misses and DQ thresholds as a second channel alongside the email.
- **Incremental loads:** move from full overwrite to watermark or change-tracking based incremental Bronze loads as data grows.
- **Observability:** log each run's batch ID, row counts and DQ results to an audit table for trend monitoring and SLAs.

---

## Sibling implementation: Azure (ADF + Databricks)

The same AdventureWorks data also powers an **Azure version**: **Azure Data Factory** (`awinterviewproject`) plus a **Databricks serverless** job, using the CSVs in this repo. It adds **Key Vault**-backed secrets, retries, an **Azure Monitor** failure alert and a **SQL freshness** check. It shows the same medallion design on two Microsoft stacks.

---

**Author:** Aisha Momin · Data Engineer
