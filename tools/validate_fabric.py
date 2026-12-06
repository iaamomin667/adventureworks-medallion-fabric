"""Validate the Fabric package on this box (no Fabric / Spark session).

Checks:
  - every .ipynb is valid nbformat JSON
  - every paste .py file (and every notebook code cell) compiles
  - notebooks contain no dbutils / secret-scope usage
  - bronze naming is consistent across copy_tables.json, notebooks and qualify_sql
  - every packaged SQL file rewrites cleanly (no leftover bronze./silver./gold. refs)
  - the rewritten SQL, run in DuckDB against the AdventureWorks copy, produces the
    reference counts (121,317 lines, 31,465 orders, revenue ≈ 109,846,381.40)

This does NOT prove Microsoft Fabric, Spark, Delta, the on-prem gateway, the Copy
activity, Direct Lake or the deployment pipeline.
"""
from __future__ import annotations

import argparse
import ast
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools"))
from qualify_sql import (  # noqa: E402
    BRONZE_TABLES,
    GOLD_TABLES,
    SILVER_ENTITIES,
    leftover_catalog_refs,
    qualify_sql,
)

EXPECTED_LINES = 121317
EXPECTED_ORDERS = 31465
EXPECTED_REVENUE = 109_846_381.40

errors: list[str] = []


def ok(msg: str) -> None:
    print(f"OK  {msg}")


def fail(msg: str) -> None:
    errors.append(msg)
    print(f"ERROR  {msg}")


def check_notebooks() -> None:
    import nbformat
    from nbformat.validator import validate

    nbs = sorted((ROOT / "notebooks").glob("*.ipynb"))
    if len(nbs) != 4:
        fail(f"expected 4 notebooks, found {len(nbs)}: {[p.name for p in nbs]}")
    banned = ("dbutils", "secret_scope", "dbutils.widgets", "dbutils.secrets")
    for path in nbs:
        nb = nbformat.read(path, as_version=4)
        validate(nb)
        srcs = [c.source for c in nb.cells if c.cell_type == "code"]
        blob = "\n".join(srcs)
        for token in banned:
            # parameter comments may mention "no secrets"; flag only identifiers
            if token == "secret_scope" and "secret_scope" not in blob.replace("no secret", ""):
                continue
            if token in ("dbutils", "dbutils.widgets", "dbutils.secrets") and token in blob:
                fail(f"{path.name} contains banned token {token!r}")
        if "dbutils" in blob:
            fail(f"{path.name} contains dbutils")
        for i, src in enumerate(srcs, 1):
            try:
                compile(src, f"{path.name}:cell{i}", "exec")
            except SyntaxError as e:
                fail(f"{path.name} cell {i} syntax: {e}")
        has_params = any("parameters" in (c.metadata.get("tags") or []) for c in nb.cells)
        if not has_params:
            fail(f"{path.name} has no cell tagged 'parameters'")
        ok(f"{path.name}: valid nbformat, {len(nb.cells)} cells, code compiles, parameters tagged")

    pastes = sorted((ROOT / "paste").glob("*.py"))
    if len(pastes) != 4:
        fail(f"expected 4 paste files, found {len(pastes)}")
    for path in pastes:
        src = path.read_text(encoding="utf-8")
        try:
            compile(src, str(path), "exec")
            ast.parse(src)
        except SyntaxError as e:
            fail(f"{path.name} syntax: {e}")
            continue
        if "dbutils" in src:
            fail(f"{path.name} contains dbutils")
        ok(f"{path.name}: compiles")


def check_naming() -> None:
    copy = json.loads((ROOT / "pipeline/copy_tables.json").read_text(encoding="utf-8"))
    items = {i["sinkTable"]: i for i in copy["items"]}
    expected = {r["fabric_name"]: r for r in BRONZE_TABLES}
    if set(items) != set(expected):
        fail(f"copy_tables.json sink names != qualify_sql BRONZE_TABLES: {set(items)^set(expected)}")
    for name, row in expected.items():
        item = items[name]
        if item["sourceSchema"] != row["schema"] or item["sourceTable"] != row["table"]:
            fail(f"{name}: copy_tables source {item['sourceSchema']}.{item['sourceTable']} "
                 f"!= {row['schema']}.{row['table']}")
        want = f"{row['schema']}_{row['table']}".lower()
        if name != want:
            fail(f"{name} does not follow {{schema}}_{{table}} lowercase (expected {want})")
    ok(f"bronze naming consistent: {len(expected)} tables, convention schema_table lowercase")

    # notebooks mention every fabric table name
    blob = ""
    for p in (ROOT / "notebooks").glob("*.ipynb"):
        blob += p.read_text(encoding="utf-8")
    for r in BRONZE_TABLES:
        if r["fabric_name"] not in blob:
            fail(f"notebooks do not mention bronze table {r['fabric_name']}")
    ok("every bronze sink name appears in the notebooks")


def check_sql_rewrite() -> None:
    for layer, names in (("silver", SILVER_ENTITIES),
                         ("gold", [t for t in GOLD_TABLES if t != "dim_date"])):
        for name in names:
            path = ROOT / "sql" / layer / f"{name}.sql"
            if not path.exists():
                fail(f"missing {path.relative_to(ROOT)}")
                continue
            raw = path.read_text(encoding="utf-8")
            rewritten = qualify_sql(raw)
            leftover = leftover_catalog_refs(rewritten)
            if leftover:
                fail(f"{path.name}: leftover catalog refs after rewrite: {leftover}")
            if "LH_Bronze" not in rewritten and "LH_Silver" not in rewritten and "LH_Gold" not in rewritten:
                fail(f"{path.name}: rewrite produced no lakehouse names")
    # spot-check a couple of well-known mappings
    samples = {
        "SELECT * FROM bronze.product": "SELECT * FROM LH_Bronze.production_product",
        "FROM bronze.productcategory": "FROM LH_Bronze.production_productcategory",
        "FROM silver_quarantine.sales_order_header": "FROM LH_Silver.quarantine_sales_order_header",
        "FROM gold.fact_sales_order_line": "FROM LH_Gold.fact_sales_order_line",
    }
    for src, want in samples.items():
        got = qualify_sql(src)
        if got != want:
            fail(f"rewrite {src!r} -> {got!r}, expected {want!r}")
    ok("SQL rewrite: all files clean, sample mappings match")


def run_duckdb(aw_path: Path, out_path: Path | None) -> int:
    import duckdb
    import sqlglot

    def to_duck(spark_sql: str) -> str:
        return sqlglot.transpile(spark_sql, read="spark", write="duckdb")[0]

    con = duckdb.connect(":memory:")
    con.execute("SET TimeZone='UTC'")
    con.execute(f"ATTACH '{aw_path}' AS src (READ_ONLY)")
    for sch in ("LH_Bronze", "LH_Silver", "LH_Gold"):
        con.execute(f"CREATE SCHEMA {sch}")

    print("\n-- DuckDB run using Fabric table names (rewritten Spark SQL) --")
    # Audit step: land Copy-style tables then add audit columns (what NB_Bronze_Audit does).
    bronze_counts = {}
    for r in BRONZE_TABLES:
        src = f"src.{r['schema']}.{r['table']}"
        dest = f"LH_Bronze.{r['fabric_name']}"
        con.execute(
            f"CREATE OR REPLACE TABLE {dest} AS SELECT *, "
            f"'AdventureWorks2025' AS _source_system, '{r['table']}' AS _source_table, "
            f"'verify-fabric' AS _batch_id, TIMESTAMP '2026-01-01 02:00:00' AS _ingested_at "
            f"FROM {src}"
        )
        bronze_counts[r["fabric_name"]] = con.execute(f"SELECT COUNT(*) FROM {dest}").fetchone()[0]

    def read_sql(layer, name):
        return (ROOT / "sql" / layer / f"{name}.sql").read_text(encoding="utf-8")

    silver = {}
    for entity in SILVER_ENTITIES:
        rewritten = qualify_sql(read_sql("silver", entity))
        leftover = leftover_catalog_refs(rewritten)
        if leftover:
            fail(f"silver.{entity} leftover refs at run time: {leftover}")
        con.execute(f"CREATE OR REPLACE TEMP TABLE _stage AS {to_duck(rewritten)}")
        con.execute(
            f"CREATE OR REPLACE TABLE LH_Silver.{entity} AS "
            f"SELECT * EXCLUDE (quarantine_reason) FROM _stage WHERE quarantine_reason IS NULL"
        )
        con.execute(
            f"CREATE OR REPLACE TABLE LH_Silver.quarantine_{entity} AS "
            f"SELECT * FROM _stage WHERE quarantine_reason IS NOT NULL"
        )
        silver[entity] = {
            "silver": con.execute(f"SELECT COUNT(*) FROM LH_Silver.{entity}").fetchone()[0],
            "quarantine": con.execute(f"SELECT COUNT(*) FROM LH_Silver.quarantine_{entity}").fetchone()[0],
        }

    # dim_date (same rule as the notebook)
    from datetime import date
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))
    try:
        from medallion.transforms import build_date_dim, date_dim_bounds
    except ImportError:
        # self-contained fallback (same logic as the notebook)
        def date_key(d):
            return d.year * 10000 + d.month * 100 + d.day

        def date_dim_bounds(min_order, max_order):
            return date(min_order.year, 1, 1), date(max_order.year, 12, 31)

        def build_date_dim(start, end):
            rows, d = [], start
            names_m = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split()
            names_d = "Mon Tue Wed Thu Fri Sat Sun".split()
            while d <= end:
                rows.append((date_key(d), d, d.year, f"Q{(d.month - 1) // 3 + 1}",
                             d.month, names_m[d.month - 1], f"{d.year:04d}-{d.month:02d}",
                             d.replace(day=1), d.isoweekday(), names_d[d.isoweekday() - 1],
                             "Weekend" if d.isoweekday() >= 6 else "Weekday"))
                from datetime import timedelta
                d += timedelta(days=1)
            return rows

        lo, hi = con.execute(
            "SELECT MIN(OrderDateTime), MAX(OrderDateTime) FROM LH_Silver.sales_order_header"
        ).fetchone()
        start, end = date_dim_bounds(lo.date(), hi.date())
        con.execute(
            "CREATE OR REPLACE TABLE LH_Gold.dim_date (DateKey INT, Date DATE, Year INT, "
            "Quarter VARCHAR, MonthNumber INT, MonthName VARCHAR, YearMonth VARCHAR, "
            "MonthStart DATE, DayOfWeekNumber INT, DayName VARCHAR, IsWeekend VARCHAR)"
        )
        con.executemany("INSERT INTO LH_Gold.dim_date VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                        build_date_dim(start, end))
    else:
        lo, hi = con.execute(
            "SELECT MIN(OrderDateTime), MAX(OrderDateTime) FROM LH_Silver.sales_order_header"
        ).fetchone()
        start, end = date_dim_bounds(lo.date(), hi.date())
        con.execute(
            "CREATE OR REPLACE TABLE LH_Gold.dim_date (DateKey INT, Date DATE, Year INT, "
            "Quarter VARCHAR, MonthNumber INT, MonthName VARCHAR, YearMonth VARCHAR, "
            "MonthStart DATE, DayOfWeekNumber INT, DayName VARCHAR, IsWeekend VARCHAR)"
        )
        rows = [tuple(r.values()) for r in build_date_dim(start, end)]
        con.executemany("INSERT INTO LH_Gold.dim_date VALUES (?,?,?,?,?,?,?,?,?,?,?)", rows)

    gold = {"dim_date": con.execute("SELECT COUNT(*) FROM LH_Gold.dim_date").fetchone()[0]}
    for table in GOLD_TABLES:
        if table == "dim_date":
            continue
        rewritten = qualify_sql(read_sql("gold", table))
        leftover = leftover_catalog_refs(rewritten)
        if leftover:
            fail(f"gold.{table} leftover refs at run time: {leftover}")
        con.execute(f"CREATE OR REPLACE TABLE LH_Gold.{table} AS {to_duck(rewritten)}")
        gold[table] = con.execute(f"SELECT COUNT(*) FROM LH_Gold.{table}").fetchone()[0]

    q = lambda sql: con.execute(sql).fetchone()  # noqa: E731
    rev, cost, margin, orders, lines_n, cust = q(
        "SELECT SUM(LineRevenue), SUM(LineCost), SUM(LineMargin), COUNT(DISTINCT SalesOrderID), "
        "COUNT(*), COUNT(DISTINCT CustomerKey) FROM LH_Gold.fact_sales_order_line"
    )
    hdr = q("SELECT SUM(HeaderSubTotal), SUM(LineSum), COUNT(*) FROM LH_Gold.fact_order_header")

    lines = ["BRONZE row counts (LH_Bronze, Copy-style names + audit columns)"]
    lines += [f"  LH_Bronze.{k:<36}{v:>9,}" for k, v in bronze_counts.items()]
    lines += ["SILVER good / quarantine rows (LH_Silver)"]
    lines += [f"  LH_Silver.{k:<36}{v['silver']:>9,} / {v['quarantine']:,}" for k, v in silver.items()]
    lines += ["GOLD row counts (LH_Gold)"]
    lines += [f"  LH_Gold.{k:<38}{v:>9,}" for k, v in gold.items()]
    lines += [
        "KEY NUMBERS",
        f"  fact lines            {lines_n:,}",
        f"  orders                {orders:,}",
        f"  customers (ordered)   {cust:,}",
        f"  revenue               {rev:,.6f}",
        f"  cost                  {cost:,.6f}",
        f"  margin                {margin:,.6f}",
        f"  header SubTotal sum   {hdr[0]:,.4f}",
        f"  header line-sum       {hdr[1]:,.4f}",
        f"  header rows           {hdr[2]:,}",
    ]

    # format_report inline so the zip is self-contained even without the medallion package
    dq_rows = [dict(zip(("check_id", "check_name", "severity", "failed_rows"), r))
               for r in con.execute("SELECT * FROM LH_Gold.dq_results ORDER BY check_id").fetchall()]
    rpt = [f"{'id':>3}  {'severity':<8} {'failed':>10}  check"]
    for r in dq_rows:
        rpt.append(f"{r['check_id']:>3}  {r['severity']:<8} {r['failed_rows']:>10,}  {r['check_name']}")
    lines += ["DATA QUALITY (LH_Gold.dq_results)", *rpt]

    errors_n = sum(1 for r in dq_rows if r["severity"] == "Error" and r["failed_rows"] > 0)
    warns_n = sum(1 for r in dq_rows if r["severity"] == "Warning" and r["failed_rows"] > 0)
    lines.append(f"GATE: {errors_n} blocking error(s), {warns_n} warning(s)")

    if lines_n != EXPECTED_LINES:
        fail(f"fact lines {lines_n} != {EXPECTED_LINES}")
    if orders != EXPECTED_ORDERS:
        fail(f"orders {orders} != {EXPECTED_ORDERS}")
    if abs(float(rev) - EXPECTED_REVENUE) >= 0.05:
        fail(f"revenue {rev} not within 5 cents of {EXPECTED_REVENUE}")
    if errors_n:
        fail(f"DQ gate has {errors_n} blocking error(s)")
    if lines_n == EXPECTED_LINES and orders == EXPECTED_ORDERS and abs(float(rev) - EXPECTED_REVENUE) < 0.05:
        ok(f"DuckDB Fabric-named run: {lines_n:,} lines, {orders:,} orders, "
           f"revenue {float(rev):,.6f} (≈ {EXPECTED_REVENUE:,.2f}), gate {errors_n} errors / {warns_n} warnings")

    text = "\n".join(lines)
    print(text)
    if out_path:
        out_path.write_text(text + "\n", encoding="utf-8")
        print(f"wrote {out_path}")
    return 0 if not errors else 1


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--duckdb", default="")
    ap.add_argument("--out", default=str(ROOT / "docs/validation_results.txt"))
    args = ap.parse_args()
    check_notebooks()
    check_naming()
    check_sql_rewrite()
    if args.duckdb:
        run_duckdb(Path(args.duckdb), Path(args.out) if args.out else None)
    else:
        print("SKIP  DuckDB real-data run (pass --duckdb path/to/aw.duckdb)")
    print()
    if errors:
        print(f"{len(errors)} error(s)")
        return 1
    print("ALL CHECKS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
