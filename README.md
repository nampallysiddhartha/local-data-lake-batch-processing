# Local Data Lake and Large-Scale Batch Processing

The project provides configuration loading, directory setup, reusable application
logging, local Spark initialization, reproducible synthetic business CSVs,
configurable defect simulation, and lossless raw batch ingestion.
Business cleaning and later pipeline stages remain placeholders.

Day 6 adds read-only PySpark quality profiling. Run `python -m src.data_quality`
with an ingested batch path to create a structured report under
`outputs/quality/`; see [quality profiling](docs/quality.md).

## Prerequisites

- 64-bit Python **3.11** (the tested project baseline).
- A 64-bit **Java 17 JDK**. Set `JAVA_HOME` to its installation directory (not
  its `bin` directory), and put `$JAVA_HOME/bin` on PATH.
- Internet access for the first dependency installation and enough disk space
  for PySpark's bundled Spark distribution. A separate Spark installation is
  unnecessary.

The pinned stack is PySpark 3.5.7, DuckDB 1.4.2, PyYAML 6.0.3 and pytest 8.4.2.
Spark 3.5.7 supports Java 17; see the
[official installation prerequisites](https://spark.apache.org/docs/3.5.7/api/python/getting_started/install.html).

## Windows PowerShell setup

Run from the repository directory:

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
$env:JAVA_HOME = 'C:\path\to\jdk-17'
$env:Path = "$env:JAVA_HOME\bin;$env:Path"
& "$env:JAVA_HOME\bin\java.exe" -version
.\.venv\Scripts\python.exe --version
.\.venv\Scripts\python.exe -m pip check
.\.venv\Scripts\python.exe -m pytest -q
```

For a project-local JDK under the ignored `.tools` directory, use its extracted
JDK directory as `JAVA_HOME`. These environment assignments apply to the current
terminal only. Paths containing spaces are supported when quoted as above.
On Linux/macOS use `python3.11 -m venv .venv`, `.venv/bin/python`, and
`export JAVA_HOME=/path/to/jdk-17` with `export PATH="$JAVA_HOME/bin:$PATH"`.

Native Windows Spark workloads involving Hadoop filesystem operations may also
require Hadoop native binaries matching Spark's bundled Hadoop runtime. For
those workloads, prefer WSL2/Linux rather than downloading unverified binaries.
The tests exercise startup, a JVM job and Python workers; they do not certify
future filesystem pipeline stages.

## Configuration and utilities

`config/settings.yaml` defines raw, cleaned, processed, log and Spark warehouse
paths, seed 42, three dataset sizes, local Spark options and application logging.
All relative paths resolve against the repository root, independent of the
terminal working directory. `load_config()` validates YAML without creating
folders. Missing files raise `FileNotFoundError`; invalid settings raise
`ValueError`. A custom root can be supplied with `project_root=...`.

```python
from src.utils import load_config, create_directories, setup_logger, initialize_spark

config = load_config()
create_directories(config)
logger = setup_logger(__name__, config)
logger.info("Environment ready")
spark = initialize_spark(config)
try:
    logger.info("Spark version: %s", spark.version)
finally:
    spark.stop()
```

Run Python examples from the repository root using the virtual environment.
Each named logger has one console handler and one UTF-8 append-only file handler.
Repeated setup does not add duplicate handlers; changing the level or file
replaces the owned handlers and closes the old file. Records include timestamp,
severity, logger name, module name and message. Propagation is disabled to avoid
root-handler duplicates. Logs default to `logs/application.log`; log rotation
is outside this initial setup. Spark JVM logging uses the separate `spark.log_level`.

The seed and dataset sizes are consumed by the explicit data generator command;
loading configuration does not generate data or change the global random state.

`initialize_spark()` creates directories, selects
the current Python interpreter for local workers unless explicitly overridden,
and returns a Spark session. The caller must stop it. Existing Spark sessions
can be reused; restart the session/process when changing startup settings such
as driver memory or the master.

## Checks

```powershell
# Fast checks only
.\.venv\Scripts\python.exe -m pytest -q -m "not spark"
# Full suite, including a real Spark startup and Python worker job
.\.venv\Scripts\python.exe -m pytest -q
```

The Spark test is not silently skipped if Java is unavailable. Fix `JAVA_HOME`
and rerun it. Generated data, virtual environments, local tools, caches, logs
and database state are excluded from Git; directory `.gitkeep` files remain tracked.

## Synthetic business data (Day 3)

```powershell
.\.venv\Scripts\python.exe -m src.data_generator --size small
```

This writes customers, products, orders and order items under `data/raw/source/`.
Use `--overwrite` to explicitly replace an existing dataset. Generation uses
`random_seed`, `dataset_sizes` (order counts), and the `generation` configuration
section. It requires no Spark session or Java. Prices and totals use integer
cents with exact decimal CSV values. See [dataset schema](docs/dataset_schema.md)
for columns, key relationships, size presets, date rules and reproducibility.

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests/test_data_generator.py
```

## Data quality simulation (Day 4)

Clean generation remains the default. Set `generation.defects.enabled: true`
or explicitly select defective mode to apply the six configurable probabilities:
missing values, duplicate keys, malformed dates, negative quantities, invalid
foreign keys and inconsistent categories.

```powershell
.\.venv\Scripts\python.exe -m src.data_generator --size small --mode defective --overwrite
# Force clean output even when defects are enabled in YAML:
.\.venv\Scripts\python.exe -m src.data_generator --size small --mode clean --overwrite
.\.venv\Scripts\python.exe -m pytest -q tests/test_defects.py
```

Both modes write `data/raw/source/generation_summary.json` with actual injected
counts, eligible counts and generation metadata. Existing CSVs and summaries
require explicit overwrite. Logs show aggregate counts without dumping records.
See [defect semantics and schema](docs/dataset_schema.md#defect-simulation-day-4)
for eligible fields, rate semantics and secondary effects. No records are cleaned
or repaired.

## Raw batch ingestion (Day 5)

Generate source CSVs first, then run with Java 17 configured:

```powershell
.\.venv\Scripts\python.exe -m src.ingestion --batch-id day5_001
# Or omit --batch-id to generate a unique UTC-based ID:
.\.venv\Scripts\python.exe -m src.ingestion
```

The four source CSVs remain unchanged. New batches are written under
`data/raw/ingested/batch_id=<id>/`, with a `records.jsonl` file per table and
`manifest.json` containing checksums and reconciled row counts. Existing batch
IDs are refused. Every record includes its batch ID, source filename, UTC
ingestion timestamp, record number and original CSV text. Explicit PySpark
string schemas retain malformed business values, while structural CSV errors
are retained as corrupt records. No business cleaning or aggregation occurs.

See [raw ingestion](docs/ingestion.md) for output schemas, count semantics,
malformed CSV handling and local writer limitations.

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests/test_ingestion.py
```

Day 7 cleans only customers and products into Parquet and quarantines rejected
rows. See [customer/product cleaning](docs/cleaning.md).

Day 8 adds validation and quarantine for orders and order items, including
foreign-key checks against the cleaned dimensions. It does not calculate KPIs;
see [transaction cleaning](docs/transactions.md).

Day 9 adds one-row-per-item transaction enrichment with decimal-safe revenue,
date dimensions, cardinality checks, and eligibility flags. See
[transaction enrichment](docs/enrichment.md).
