"""Generate Fabric .ipynb notebooks and cell-by-cell .py paste files from one source."""
from __future__ import annotations

import json
import sys
from pathlib import Path

import nbformat
from nbformat.v4 import new_code_cell, new_markdown_cell, new_notebook

ROOT = Path(__file__).resolve().parents[1]
SQL_DIR = ROOT / "sql"
sys.path.insert(0, str(ROOT / "tools"))
from qualify_sql import (  # noqa: E402
    AUDIT_COLUMNS,
    BRONZE_TABLES,
    GOLD_TABLES,
    SILVER_ENTITIES,
    SOURCE_SYSTEM,
)

# ---------------------------------------------------------------------------
# Shared code cells (plain Python; Fabric injects `spark`. No dbutils.)
# ---------------------------------------------------------------------------

PARAMS = f'''# This is the parameters cell.
# In Fabric: click the "..." menu on this cell -> Toggle parameter cell.
# A pipeline Notebook activity can override any of these with baseParameters of the same name.
# There are no secrets here. The Copy activity (not these notebooks) talks to SQL Server.

workspace_name = "AW-Medallion-Dev"   # used only if you switch use_three_part_names on
lh_bronze = "LH_Bronze"
lh_silver = "LH_Silver"
lh_gold = "LH_Gold"
# If SHOW TABLES lists a schema (usually dbo) and two-part names fail, set these to "dbo".
bronze_schema = ""
silver_schema = ""
gold_schema = ""
use_three_part_names = "false"        # "true" -> `AW-Medallion-Dev`.`LH_Bronze`.`sales_customer`
batch_id = ""                         # empty = generate one
source_system = "{SOURCE_SYSTEM}"
'''

HELPERS = '''# Shared helpers (same text in every notebook). `spark` is already in the Fabric session.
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
        out = re.sub(r"\\b" + re.escape(old) + r"\\b", new, out)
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
'''

# The catalog constants are injected as JSON so the cell stays valid Python.
CATALOG_CELL = None  # filled in main()


QUALITY = '''def evaluate_dq(results):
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
    return "\\n".join(lines)


class DataQualityError(RuntimeError):
    """Raised so the Fabric pipeline marks the notebook activity as failed."""
'''

DATE_DIM = '''def date_key(d):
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
'''


def load_sql(layer: str) -> dict:
    names = SILVER_ENTITIES if layer == "silver" else [t for t in GOLD_TABLES if t != "dim_date"]
    return {n: (SQL_DIR / layer / f"{n}.sql").read_text(encoding="utf-8") for n in names}


def catalog_cell() -> str:
    return (
        "BRONZE_TABLES = " + json.dumps(BRONZE_TABLES, indent=2) + "\n"
        "SILVER_ENTITIES = " + json.dumps(list(SILVER_ENTITIES), indent=2) + "\n"
        "GOLD_TABLES = " + json.dumps(list(GOLD_TABLES), indent=2) + "\n"
        "AUDIT_COLUMNS = " + json.dumps(list(AUDIT_COLUMNS)) + "\n"
        "SOURCE_SYSTEM = " + json.dumps(SOURCE_SYSTEM) + "\n"
        "print('Expected bronze tables (Copy activity sink names):')\n"
        "for r in BRONZE_TABLES:\n"
        "    print(f\"  {r['schema']}.{r['table']:<24} ->  {lh_bronze}.{r['fabric_name']}\")\n"
    )


# ---------------------------------------------------------------------------
# Notebook contents
# ---------------------------------------------------------------------------

def nb_bronze_audit():
    return [
        ("md", """# NB_Bronze_Audit (optional)

Run this **after** `PL_Bronze_Ingest` has copied the 12 AdventureWorks tables into `LH_Bronze`.

It does two things:

1. **Verifies** that every expected bronze table landed, and prints a row-count report.
2. **Adds audit columns** if the Copy activity did not: `_source_system`, `_source_table`, `_batch_id`, `_ingested_at`.
   Silver needs `_ingested_at` for dedup. If the columns already exist, only rows where `_ingested_at` is null are stamped (so an incremental append is safe).

**Attach lakehouses before you run:** default = `LH_Bronze`.

**Bronze naming convention (required):** `{schema}_{table}` in lowercase.
Example: `Sales.SalesOrderHeader` → `sales_salesorderheader`. The full list is in the next cells and in `pipeline/copy_tables.json`.
"""),
        ("code", PARAMS, {"tags": ["parameters"]}),
        ("code", catalog_cell()),
        ("code", HELPERS),
        ("md", """## Check each bronze table and add audit columns

The cell below fails the notebook if any expected table is missing — fix the Copy activity sink names before running silver.
"""),
        ("code", '''summary = []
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
'''),
    ]


def nb_silver():
    sql = load_sql("silver")
    sql_cell = "SILVER_SQL = " + json.dumps(sql, indent=2) + "\nprint(f'Loaded {len(SILVER_SQL)} silver SQL texts')\n"
    return [
        ("md", """# NB_Silver

Cleansed, typed, deduplicated silver tables in `LH_Silver`.

For each entity the notebook runs the **same Spark SQL** as the Databricks package (`sql/silver/*.sql`):

- `TRY_CAST` type conversion (bad values become null instead of failing the job)
- `ROW_NUMBER() ... ORDER BY ModifiedDate DESC, _ingested_at DESC` keeps the latest version per key
- status routing (Open / Fulfilled / Exception) and channel (Online / Reseller)
- rows that break a rule get a `quarantine_reason` and go to `LH_Silver.quarantine_<entity>`
- SCD Type 2 for salesperson territory (`salesperson_territory_scd2`)

**Attach lakehouses:** default = `LH_Silver`, also add `LH_Bronze`.
Run **after** `PL_Bronze_Ingest` and (recommended) `NB_Bronze_Audit`.
"""),
        ("code", PARAMS, {"tags": ["parameters"]}),
        ("code", catalog_cell()),
        ("code", HELPERS),
        ("code", sql_cell),
        ("md", "## Transform each entity and split quarantine rows"),
        ("code", '''report = []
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
'''),
    ]


def nb_gold():
    sql = load_sql("gold")
    sql_cell = "GOLD_SQL = " + json.dumps(sql, indent=2) + "\nprint(f'Loaded {len(GOLD_SQL)} gold SQL texts')\n"
    return [
        ("md", """# NB_Gold

Star schema in `LH_Gold` for a Direct Lake semantic model, plus `dq_results` (17 checks).

Dimensions: `dim_territory`, `dim_salesperson`, `dim_salesperson_scd2`, `dim_customer`, `dim_product`, `dim_date`.
Facts: `fact_sales_order_line` (grain = order line), `fact_order_header` (grain = order, with header-vs-line reconciliation).

`dim_date` is built in Python (a calendar is not a SQL job) covering whole years of order dates.
The other tables use the **same Spark SQL** as the Databricks package (`sql/gold/*.sql`).

Error-severity failures in `dq_results` raise at the end so the pipeline stops and the semantic model keeps yesterday's data.
`NB_DQ_Checks` reprints the headline numbers (expect **121,317** lines, **31,465** orders, revenue **≈ 109,846,381.40** on the AdventureWorks2025 copy this was built against).

**Attach lakehouses:** default = `LH_Gold`, also add `LH_Silver` and `LH_Bronze` (the conservation checks read bronze and quarantine).
"""),
        ("code", PARAMS, {"tags": ["parameters"]}),
        ("code", catalog_cell()),
        ("code", HELPERS),
        ("code", QUALITY),
        ("code", DATE_DIM),
        ("code", sql_cell),
        ("md", "## Build dim_date and the rest of the star schema"),
        ("code", '''# dim_date from the order-date range (whole years).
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
'''),
        ("md", "## Data-quality gate (blocking Errors fail the notebook)"),
        ("code", '''results = [r.asDict() for r in
           load_table(gold_name("dq_results")).orderBy("check_id").collect()]
print(format_report(results))
verdict = evaluate_dq(results)
if verdict["errors"]:
    raise DataQualityError(
        f"{len(verdict['errors'])} blocking data-quality check(s) failed: "
        + "; ".join(e["check_name"] for e in verdict["errors"])
    )

exit_notebook(f"gold ok batch={BATCH_ID} warnings={len(verdict['warnings'])}")
'''),
    ]


def nb_dq():
    sql = load_sql("gold")
    dq_sql = sql["dq_results"]
    sql_cell = "DQ_SQL = " + json.dumps(dq_sql) + "\n"
    return [
        ("md", """# NB_DQ_Checks

Reconciliation and quality report against `LH_Gold` (recomputes the 17 checks, so you can run this notebook on its own).

On the AdventureWorks2025 copy this package was built against, you should see:

| KPI | Expected |
|---|---|
| Order lines (`fact_sales_order_line`) | **121,317** |
| Orders (`fact_order_header`) | **31,465** |
| Revenue (`SUM(LineRevenue)`) | **≈ 109,846,381.40** |

A few cents of difference can appear if a tool rounds each line to 4 decimals (Power BI did; gold keeps exact `LineTotal` at 6 decimals, which sums to 109,846,381.3999 ≈ .40).

Severity **Error** with `failed_rows > 0` raises and fails the pipeline. Warnings are printed (for example, lines with no cost period). Info is informational (including a bad-join demo).

**Attach lakehouses:** default = `LH_Gold`, also add `LH_Silver` and `LH_Bronze`.
"""),
        ("code", PARAMS, {"tags": ["parameters"]}),
        ("code", catalog_cell()),
        ("code", HELPERS),
        ("code", QUALITY),
        ("code", sql_cell),
        ("md", "## Headline KPIs"),
        ("code", '''EXPECTED_LINES = 121317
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
'''),
        ("md", "## 17 data-quality checks"),
        ("code", '''# Recompute (does not depend on NB_Gold having already written dq_results).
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
'''),
    ]


# ---------------------------------------------------------------------------
# Writers
# ---------------------------------------------------------------------------

def to_ipynb(cells, path: Path, name: str):
    nb = new_notebook(
        metadata={
            "kernelspec": {
                "display_name": "Synapse PySpark",
                "language": "python",
                "name": "synapse_pyspark",
            },
            "language_info": {"name": "python"},
        }
    )
    for cell in cells:
        kind, src = cell[0], cell[1]
        meta = cell[2] if len(cell) > 2 else {}
        fab = {"language": "python", "language_group": "synapse_pyspark"}
        if kind == "md":
            c = new_markdown_cell(src.strip("\n"))
        else:
            c = new_code_cell(src.strip("\n"))
            c["metadata"]["tags"] = meta.get("tags", [])
            c["metadata"]["microsoft"] = fab
        nb.cells.append(c)
    path.parent.mkdir(parents=True, exist_ok=True)
    nbformat.write(nb, path)
    # nbformat may rewrite; validate
    nbformat.validate(nbformat.read(path, as_version=4))
    print(f"wrote {path.relative_to(ROOT)} ({len(nb.cells)} cells)")


def to_paste(cells, path: Path):
    chunks = [
        f"# {path.stem} — paste-ready Fabric notebook",
        "# Paste one CELL block at a time into a new Fabric notebook (PySpark).",
        "# Or paste the whole file and split at the '# %%' lines.",
        "# In Fabric, mark the parameters cell: cell '...' menu -> Toggle parameter cell.",
        "# Attach the lakehouses listed in the first markdown cell before you run.",
        "",
    ]
    n = 0
    for cell in cells:
        kind, src = cell[0], cell[1]
        meta = cell[2] if len(cell) > 2 else {}
        src = src.strip("\n")
        n += 1
        tag = "parameters" if "parameters" in meta.get("tags", []) else kind
        chunks.append(f"# %%  CELL {n} ({tag})")
        if kind == "md":
            for line in src.splitlines() or [""]:
                chunks.append("# " + line if line else "#")
        else:
            chunks.append(src)
        chunks.append("")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(chunks) + "\n", encoding="utf-8")
    compile(path.read_text(encoding="utf-8"), str(path), "exec")
    print(f"wrote {path.relative_to(ROOT)}")


def main():
    specs = [
        ("NB_Bronze_Audit", nb_bronze_audit),
        ("NB_Silver", nb_silver),
        ("NB_Gold", nb_gold),
        ("NB_DQ_Checks", nb_dq),
    ]
    for name, fn in specs:
        cells = fn()
        to_ipynb(cells, ROOT / "notebooks" / f"{name}.ipynb", name)
        to_paste(cells, ROOT / "paste" / f"{name}.py")
    print("done")


if __name__ == "__main__":
    main()
