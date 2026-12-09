"""Run the Databricks notebooks locally with PySpark + Delta Lake.

The notebooks in ../notebooks are Databricks "source format" .py files written for a Unity Catalog
workspace: they read from /Volumes/workspace/retail/raw/..., use three-level table names
(workspace.retail_bronze.transactions) and 04_query.py contains `%sql` cells. Local Spark has none of
that, so before executing each notebook this runner rewrites it in memory (the files on disk are never
changed):

  * /Volumes/workspace/retail/raw/final_project_retail  ->  --src
  * /Volumes/workspace/retail/raw/app_exports           ->  --export  (default: app/data, or
                                                            local/_sample_exports for sample data)
  * workspace.retail_<layer>                            ->  retail_<layer>  (local default catalog)
  * `# MAGIC %sql` cells                                ->  display(spark.sql(...)), `USE CATALOG` skipped
  * `# MAGIC %md` cells                                 ->  skipped

It also provides the two Databricks globals the notebooks use (`spark`, `display`), pins the session
time zone to UTC (the Databricks default) and keeps tables in a persistent local Derby metastore.

Usage (from the repo root):
    python local/run_pipeline.py --src /path/to/final_project_retail          # all four notebooks
    python local/run_pipeline.py --src /path/to/final_project_retail 03 04    # only some

No source data? Generate a small synthetic dataset with the same schema first:
    python local/make_sample_data.py
    python local/run_pipeline.py --src local/_sample_data/final_project_retail

Sample folders carry a `_SAMPLE_DATA` marker; their exports default to local/_sample_exports so the
committed dashboard data in app/data is never overwritten by synthetic numbers.

Requires: pip install -r local/requirements.txt  (and Java 17+)
"""

from __future__ import annotations

import argparse
import os
import re
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
NOTEBOOKS = sorted((ROOT / "notebooks").glob("[0-9][0-9]_*.py"))
WAREHOUSE = ROOT / "local" / "_warehouse"
METASTORE = ROOT / "local" / "_metastore"

DBX_SRC = "/Volumes/workspace/retail/raw/final_project_retail"
DBX_EXPORT = "/Volumes/workspace/retail/raw/app_exports"
CELL_SEP = "# COMMAND ----------"
SAMPLE_MARKER = "_SAMPLE_DATA"  # written by make_sample_data.py


def build_spark():
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.master("local[*]")
        .appName("retail-medallion-local")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.warehouse.dir", str(WAREHOUSE))
        # persistent Derby metastore so tables survive between runs (like a real catalog)
        .config("spark.hadoop.javax.jdo.option.ConnectionURL", f"jdbc:derby:;databaseName={METASTORE};create=true")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.driver.memory", "4g")
        .config("spark.ui.showConsoleProgress", "false")
    )
    spark = configure_spark_with_delta_pip(builder).enableHiveSupport().getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def make_display():
    from pyspark.sql import DataFrame

    def display(obj, n: int = 40):
        if isinstance(obj, DataFrame):
            obj.show(n, truncate=False)
        else:
            print(obj)

    return display


def localize(source: str, src: str, export: str) -> str:
    """Turn a Databricks source-format notebook into plain Python that runs on local Spark."""
    source = source.replace(DBX_SRC, src).replace(DBX_EXPORT, export)
    source = re.sub(r"\bworkspace\.(retail_\w+)", r"\1", source)

    cells = []
    for cell in source.split(CELL_SEP):
        lines = [ln for ln in cell.strip().splitlines() if ln.strip() and ln.strip() != "# Databricks notebook source"]
        if lines and all(ln.startswith("# MAGIC") for ln in lines):
            body = [re.sub(r"^# MAGIC ?", "", ln) for ln in lines]
            magic = body[0].strip()
            if magic == "%sql":
                for stmt in "\n".join(body[1:]).split(";"):
                    code = "\n".join(ln for ln in stmt.splitlines() if not ln.strip().startswith("--")).strip()
                    if code and not code.upper().startswith("USE CATALOG"):
                        title = next((ln.strip() for ln in stmt.splitlines() if ln.strip().startswith("--")), "")
                        cells.append(f"print({title!r})\ndisplay(spark.sql({code!r}))")
            # %md and other magics are documentation only
            continue
        cells.append(cell)
    return f"\n{CELL_SEP}\n".join(cells)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--src", required=True, help="path to the unzipped final_project_retail folder")
    ap.add_argument("--export", help="where 04 writes the app CSVs (default: app/data; "
                                     "local/_sample_exports for sample data)")
    ap.add_argument("only", nargs="*", help="notebook prefixes to run, e.g. 01 02")
    args = ap.parse_args()

    src = Path(args.src).resolve()
    if not src.is_dir():
        sys.exit(f"--src not found: {src}")
    if args.export:
        export = Path(args.export).resolve()
    elif (src / SAMPLE_MARKER).exists():
        export = ROOT / "local" / "_sample_exports"
        print(f"Sample data detected: app exports go to {export.relative_to(ROOT)} (app/data is left untouched).\n"
              f"View them with: RETAIL_APP_DATA={export.relative_to(ROOT)} streamlit run app/app.py")
    else:
        export = ROOT / "app" / "data"
    src, export = str(src), str(export)
    os.chdir(ROOT / "local")  # keep derby.log etc. out of the repo root

    spark = build_spark()
    display = make_display()

    for nb in NOTEBOOKS:
        if args.only and not any(nb.name.startswith(p) for p in args.only):
            continue
        print(f"\n{'=' * 100}\n▶ {nb.name}\n{'=' * 100}")
        t0 = time.time()
        code = compile(localize(nb.read_text(encoding="utf-8"), src, export), str(nb), "exec")
        exec(code, {"spark": spark, "display": display, "__name__": "__main__"})
        print(f"✔ {nb.name} finished in {time.time() - t0:.1f}s")

    spark.stop()


if __name__ == "__main__":
    sys.exit(main())
