"""Run the notebooks end to end on open-source Spark + Delta Lake, without Databricks.

    pip install -r tools/requirements.txt
    python tools/run_local.py

The notebooks stay exactly as they are for Databricks. This runner replaces only what the open-source
engine does not have:

  Databricks                         here
  Auto Loader (`cloudFiles`)         Spark's file stream source (same checkpoint, same availableNow)
  Unity Catalog volume               a temporary folder
  `display`, `%sql`, `dbutils.fs`    small stand-ins

It proves that the logic works: transformations, MERGE, checkpoints, SCD2. It does not prove anything
about Auto Loader's file discovery, serverless compute or Unity Catalog permissions.
"""

import json
import os
import pathlib
import re
import shutil
import sys
import tempfile

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

ROOT = pathlib.Path(__file__).resolve().parent.parent
WORK = pathlib.Path(tempfile.mkdtemp(prefix="clinical_"))


def session() -> SparkSession:
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("clinical-lakehouse-local")
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "3g"))
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.warehouse.dir", str(WORK / "warehouse"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
        # On Databricks every new table is Delta unless you say otherwise.
        .config("spark.sql.sources.default", "delta")
        .config("spark.sql.legacy.createHiveTableByDefault", "false")
        # Databricks infers the schema in Auto Loader; the file source needs to be told it may.
        .config("spark.sql.streaming.schemaInference", "true")
    )
    jars = os.environ.get("DELTA_JARS")  # comma-separated paths, when Maven is not reachable
    builder = builder.config("spark.jars", jars) if jars else configure_spark_with_delta_pip(builder)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


class _Fs:
    @staticmethod
    def rm(path, recurse=False):
        shutil.rmtree(path, ignore_errors=True)


class _Dbutils:
    fs = _Fs()


def to_open_source(code: str) -> str:
    """Translate the few Databricks-only constructs. Everything else runs unchanged."""
    code = code.replace('"/Volumes/', f'"{WORK}/Volumes/').replace('f"/Volumes/', f'f"{WORK}/Volumes/')
    code = re.sub(r'^spark\.sql\(f"(USE CATALOG|CREATE VOLUME)[^\n]*\n', "", code, flags=re.M)
    code = code.replace(
        '.format("cloudFiles")', '.format("json").option("recursiveFileLookup", "true")'
    )
    return re.sub(r'\s*\.option\("cloudFiles\.[^\n]*', "", code)


def sql_cell(spark, source: str) -> None:
    body = "\n".join(line for line in source.splitlines()[1:] if not line.strip().startswith("--"))
    for statement in filter(None, (s.strip() for s in body.split(";"))):
        show(spark.sql(statement))


def show(df, *_args, **_kwargs) -> None:
    if df.columns:
        df.show(12, truncate=60)


def run(spark, name: str, scale: dict | None = None, order: list[int] | None = None) -> dict:
    """Execute a notebook's code cells. `order` repeats or reorders cells, as the notebook asks for."""
    cells = json.loads((ROOT / "notebooks" / name).read_text(encoding="utf-8"))["cells"]
    env = {"spark": spark, "display": show, "dbutils": _Dbutils()}
    order = order or [i for i, c in enumerate(cells) if c["cell_type"] == "code"]
    for i in order:
        source = "".join(cells[i]["source"])
        print(f"\n--- {name} [{i}]", flush=True)
        if source.startswith("%sql"):
            sql_cell(spark, source)
            continue
        source = to_open_source(source)
        for key, value in (scale or {}).items():
            source = re.sub(rf"^({key}\s*=\s*)[\d_]+", rf"\g<1>{value}", source, flags=re.M)
        exec(compile(source, f"{name}[{i}]", "exec"), env)
    return env


def expect(label: str, got, wanted) -> None:
    print(f"{'PASS' if got == wanted else 'FAIL'}  {label}: {got}")
    if got != wanted:
        sys.exit(f"{label}: expected {wanted}, got {got}")


def main() -> None:
    spark = session()
    rows = lambda table, where="true": spark.table(f"clinical_demo.{table}").filter(where).count()  # noqa: E731

    run(spark, "01_medallion_base.ipynb")
    small = {"N_ENCOUNTERS": 80_000, "N_PATIENTS": 10_000, "N_EVENTS": 90_000, "N_DUPLICATES": 5_000}
    run(spark, "02_multisource.ipynb", scale=small)
    # Notebook 03 must be run in the order it documents, with C2, D2 and E4 repeated on purpose.
    nb = "03_streaming_autoloader_scd2.ipynb"
    a, b, reset, c1, c2, c3, c4, d1, d2, d3 = 2, 4, 6, 9, 11, 13, 15, 18, 20, 22
    e1, e2, e3, e4, f, g, h, h2, h3 = 25, 27, 29, 31, 33, 35, 37, 39, 41
    order = [a, b, reset, c1, c2, c3, c2, c3, c4, c2, c3, d1, d2, d3, d2, d3]
    order += [e1, e2, e3, e4, e4, f, g, h]
    env = run(spark, nb, order=order)
    before = {r.department: r.severity for r in spark.table("clinical_demo.platinum_department_risk").collect()}
    silver_before_fault = rows("silver_machine_events")
    for i in (h2, c2, d2, h3):  # same session, so the cells see each other's variables
        source = to_open_source("".join(json.loads((ROOT / "notebooks" / nb).read_text())["cells"][i]["source"]))
        print(f"\n--- {nb} [{i}]", flush=True)
        exec(compile(source, f"{nb}[{i}]", "exec"), env)
    after = {r.department: r.severity for r in spark.table("clinical_demo.platinum_department_risk").collect()}

    print("\n=== what the notebooks promise ===")
    expect("01 duplicates removed, one row merged in", rows("silver_encounters"), 2001)
    # Read the rate the notebook publishes, not one recomputed here: a check that recomputes the
    # metric passes even when the published column is wrong (it did, until 18 Dec 2026).
    wrong_rows = spark.sql("""SELECT COUNT(*) FROM clinical_demo.gold_department_daily
                              WHERE ABS(readmission_rate_30d - readmissions_30d / admissions) > 0.001""").first()[0]
    expect("01 published rate = readmissions / all admissions, every row", wrong_rows, 0)
    worst = spark.sql("""SELECT MAX(r) FROM (SELECT AVG(readmission_rate_30d) r
                         FROM clinical_demo.gold_department_daily GROUP BY department)""").first()[0]
    expect("01 published rate stays below 0.5 in every department", worst < 0.5, True)
    expect("02 duplicates removed", rows("silver_encounters_s2"), 80_000)
    expect("03 each event ingested once, after three ingestions", silver_before_fault, 250_000)
    expect("03 dim_patient after day 1 (rows, current, closed)", env["dim_day1"], (801, 801, 0))
    expect("03 dim_patient after day 2, run twice", env["dim_day2"], (847, 806, 41))
    overlap = spark.sql("""SELECT COUNT(*) FROM (SELECT patient_id FROM clinical_demo.dim_patient
                           WHERE is_current GROUP BY patient_id HAVING COUNT(*) > 1)""").first()[0]
    expect("03 patients with two current versions", overlap, 0)
    expect("03 departments out of control before the fault", [d for d, s in before.items() if s == "HIGH"], [])
    expect("03 departments out of control after the fault", [d for d, s in after.items() if s == "HIGH"], ["Neurology"])
    spark.stop()
    shutil.rmtree(WORK, ignore_errors=True)


if __name__ == "__main__":
    main()
