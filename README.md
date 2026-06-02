# Wind Turbine Telemetry Pipeline — Databricks Asset Bundle

A PySpark pipeline that ingests raw wind-turbine CSVs from a Unity Catalog
Volume, cleans them, computes per-turbine daily statistics, flags anomalous
turbines, and writes the results to Delta tables. Implemented as a
**Databricks Asset Bundle** so it deploys to any workspace with one command.

Built **test-first**: every transformation has a failing pytest test written
before the code that makes it pass.

---

## Architecture

```
sample_data/*.csv  (UC Volume: /Volumes/wind_dev/raw/turbines)
        │
        ▼  bronze.ingest.read_raw
  raw DataFrame  (with ingestion_file lineage column)
        │
        ▼  silver.clean.clean
  wind_dev.silver.power_readings   (Delta)
        │           │
        ▼           ▼
 gold.stats.summarise        gold.anomalies.detect_anomalies
  wind_dev.gold.daily_summary  →  wind_dev.gold.daily_anomalies
```

Three Workflow tasks wire it together: `ingest_clean → summarise → detect_anomalies`.

---

## What's in the repo

```
.
├── databricks.yml                       # Bundle root; dev target with workspace URL
├── resources/
│   └── wind_pipeline.job.yml            # Workflow DAG (3 python_wheel_tasks)
├── pyproject.toml                       # Wheel build + 3 console-script entry points
│
├── src/wind_pipeline/                   # The package (medallion structure)
│   ├── schemas.py                       # Locked raw schema
│   ├── bronze/ingest.py                 # CSV → DataFrame
│   ├── silver/clean.py                  # null-impute + impossible-value handling
│   ├── gold/stats.py                    # daily summary (min/max/avg)
│   ├── gold/anomalies.py                # leave-one-out z-score detection
│   ├── entrypoints.py                   # CLI entry points called by the job tasks
│   └── logging_setup.py                 # stdlib logging config
│
├── tests/unit/                          # 9 unit tests across 4 files — all green
│   ├── conftest.py                      # Spark session fixture (local / Connect / Serverless)
│   ├── test_schemas.py
│   ├── test_bronze_clean.py
│   ├── test_gold_summary.py
│   └── test_gold_anomalies.py
│
├── sample_data/                         # 3 CSVs, 15 turbines × 31 days
└── Medallion_Test_Cells.py              # Notebook that runs pytest in-process on Databricks
```

---

## Test suite

All tests pass:

```
collected 9 items
tests/unit/test_schemas.py            ..       [2/9]  PASSED
tests/unit/test_bronze_clean.py       ...      [5/9]  PASSED
tests/unit/test_gold_summary.py       .        [6/9]  PASSED
tests/unit/test_gold_anomalies.py     ...      [9/9]  PASSED
```

The Spark fixture in `tests/conftest.py` auto-detects the runtime:

- `SPARK_REMOTE` env var present → Databricks Serverless / Connect, reuse the session
- `DB_CONNECT=1` → Databricks Connect from a laptop
- Otherwise → local in-process Spark

So the same test code runs in three environments without modification.

---

## How to deploy & run (paid Databricks workspace)

Requires the Databricks CLI v0.205+ and a workspace with Unity Catalog
enabled.

### 1. Auth + edit `databricks.yml`

```bash
databricks auth login --host https://<your-workspace>.cloud.databricks.com --profile dev
```

Open `databricks.yml` and replace `targets.dev.workspace.host` with your
workspace URL.

### 2. One-time UC setup (in a Databricks SQL cell)

```sql
CREATE CATALOG IF NOT EXISTS wind_dev;
CREATE SCHEMA  IF NOT EXISTS wind_dev.raw;
CREATE SCHEMA  IF NOT EXISTS wind_dev.silver;
CREATE SCHEMA  IF NOT EXISTS wind_dev.gold;
CREATE VOLUME  IF NOT EXISTS wind_dev.raw.turbines;
```

Upload the three `sample_data/data_group_*.csv` files into the
`wind_dev.raw.turbines` Volume (Catalog Explorer → Upload, or `dbutils.fs.cp`).

### 3. Validate, deploy, run

```bash
databricks bundle validate --target dev      # parses YAML, checks references
databricks bundle deploy   --target dev      # builds wheel, uploads, creates job
databricks bundle run wind_pipeline_job --target dev
```

After the run completes you'll have three Delta tables:

| Table | Rows | What |
|---|---|---|
| `wind_dev.silver.power_readings` | ~11,160 | Cleaned readings, one per (timestamp, turbine) |
| `wind_dev.gold.daily_summary` | 465 | min/max/avg per turbine per day |
| `wind_dev.gold.daily_anomalies` | 465 (≈35 flagged) | Anomaly z-scores per turbine per day |

---

## How to run on Databricks Free Edition

The same code works on Free Edition Serverless **with one caveat**: Free Edition
restricts how `python_wheel_task` resolves wheel artifacts uploaded by
bundles. The bundle still validates and deploys, and the job appears in
Workflows, but the wheel-task entry-point lookup fails at runtime.

**Workaround on Free Edition:** call the entry points directly from a
notebook. The `Medallion_Test_Cells.py` notebook demonstrates this pattern:

```python
import sys
sys.path.insert(0, "/Workspace/Users/<you>/Colibri_Tech_Task/src")
from wind_pipeline.entrypoints import ingest_clean, summarise, detect_anomalies

ingest_clean(["--source-volume", "/Volumes/wind_dev/raw/turbines", "--catalog", "wind_dev"])
summarise(["--catalog", "wind_dev"])
detect_anomalies(["--catalog", "wind_dev", "--std-threshold", "2.0"])
```

This was the development path — pipeline verified end-to-end on Free Edition
this way before the bundle was added on top.

---

## Design decisions

### Cleaning
- **Drop missing keys, null impossible values, then impute** — a single bad
  column shouldn't lose the row's other valid readings.
- **Per-turbine median imputation** (not mean) — robust to short sensor spikes.
- **No statistical outlier removal in cleaning** — would mask the anomalies the
  gold layer is supposed to surface.

### Anomaly detection — leave-one-out z-score
With only 15 turbines, a single severe outlier on the naive cross-sectional
mean drags the mean toward itself and inflates σ enough to mask its own
z-score below the 2σ threshold. Computing the fleet mean and σ **excluding
the candidate** removes that self-masking effect. Implementation uses sum +
sum-of-squares window aggregates so it's O(N), no self-join required.

### Storage — Delta + idempotent overwrite
Both summary and anomaly tables use `(turbine_id, period_date)` as a natural
primary key and the entry points write with `.mode("overwrite")`, so re-runs
over overlapping daily appends are safe.

### Schema — locked explicitly
`schemas.py` declares the raw schema as a `StructType` constant and the
bronze read uses it (`spark.read.schema(RAW_SCHEMA)`). Any drift in the CSV
shape fails fast at ingest, not silently downstream.

---

## How the TDD loop went

For each module the cycle was: red test → minimum code → green test → refactor.

| Order | Module | First failing assertion | What made it green |
|---|---|---|---|
| 1 | `schemas.py` | "schema has 5 fields with these types" | StructType constant |
| 2 | `silver/clean.py` | "drops rows missing turbine_id or timestamp" | `df.where()` predicate |
| 3 | `silver/clean.py` | "impossible values get imputed to per-turbine median" | window + `percentile_approx` |
| 4 | `gold/stats.py` | "min/max/avg per turbine per calendar day" | `groupBy + agg` |
| 5 | `gold/anomalies.py` | "5σ outlier flagged" | naive z-score — **failed**, switched to leave-one-out |
| 6 | `gold/anomalies.py` | "zero-variance day flags nobody" | guard for `std=0` |

The leave-one-out switch is the test-driven payoff most worth highlighting —
the naive implementation passed the simplest test but the small-sample
isolation test caught the self-masking bug.

---

## Things I'd do next

1. **Per-turbine historical baseline** as a second anomaly signal — currently
   we compare across the fleet on the same day, not against the same turbine's
   own history.
2. **Auto Loader** (`cloudFiles`) on the bronze volume so new daily CSVs are
   picked up incrementally without a full re-scan.
3. **Data-quality assertions** between bronze and silver — row-count
   thresholds, schema enforcement — via DLT expectations or pytest-style
   guards.
4. **Resolve the Free Edition wheel-task limitation** — either by switching
   the task type to `notebook_task` (less production-clean), or moving to a
   paid workspace where `python_wheel_task` resolves bundle artifacts
   natively.
5. **Integration tests** for the storage layer (write to a Delta table, re-run,
   assert idempotency). Currently only the in-process unit tests run; the
   storage round-trip is verified manually.

---

## Notes

- **Why medallion folders** (`bronze/`, `silver/`, `gold/`): explicit
  separation between read/clean/aggregate stages, matches the Databricks
  recommended pattern, makes the intent obvious from the import path.
- **Why a Bundle and not a Terraform module**: bundles are the Databricks-native
  IaC for code + jobs + permissions, and they handle wheel build/upload as
  part of deploy. Terraform would be appropriate for cross-cutting infra
  (workspaces, networking) but is overkill for a single project.
- **Why no integration tests in CI**: tests that write to Delta need a real
  Spark + Delta runtime, which is heavy for a unit-test CI. The pattern would
  be a separate `wind_pipeline_tests` job in the bundle that runs on a job
  cluster — sketched in the design doc but not implemented to keep the
  submission tight.
