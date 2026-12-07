# Raw batch ingestion

`src/ingestion.py` ingests exactly `customers.csv`, `products.csv`, `orders.csv`
and `order_items.csv` from `paths.raw/source`. Other files such as generation
summaries are ignored. It requires the existing Python environment and Java 17.
No additional dependencies or native Hadoop Windows binaries are required by
the local JSONL writer.

## Explicit schemas and preservation

`SOURCE_COLUMNS` defines the expected ordered headers; `CSV_SCHEMAS` explicitly
assigns PySpark `StringType` to every business column and `_corrupt_record`.
Schema inference and numeric/date casts are disabled. For example, `-3`,
`not-an-int`, `not-a-date`, invalid foreign keys, duplicate IDs and padded
categories survive without conversion, deduplication, normalization or repair.
Empty CSV fields become SQL null in parsed columns; the exact empty token and
quoting remain available in `_raw_record`. The original source bytes are never
modified. Headers must exactly match the schema, including order and case.

A lightweight Python CSV framing pass streams logical records into temporary
JSON envelopes using an explicit envelope schema. It does not convert business
values. PySpark `from_csv` parses each original record with the explicit CSV
schema in permissive mode. This approach preserves blank records and surplus
fields that a direct CSV reader could otherwise skip or truncate. It also avoids
Spark column pruning changing whether malformed records are detected.

Only the final record separator is excluded from parser input; `_raw_record`
retains it. Quoted commas, doubled quotes, embedded newlines, CRLF and files
without final newlines are supported. Input is UTF-8 with an optional BOM.
Undecodable input fails the batch explicitly rather than being replaced or
silently skipped. Missing files and invalid/missing headers also fail the batch.

## Published layout

```text
data/raw/ingested/batch_id=<id>/
  customers/records.jsonl
  products/records.jsonl
  orders/records.jsonl
  order_items/records.jsonl
  manifest.json
```

Each JSONL record contains the table's business columns plus:

| Field | Explicit Spark type | Meaning |
| --- | --- | --- |
| `_corrupt_record` | STRING | Full original CSV record for structural errors; otherwise null |
| `_raw_record` | STRING | Original CSV text for every record, including its record separator if present |
| `_source_record_number` | LONG | One-based logical record/recovery-chunk number, excluding the header |
| `_parse_error` | STRING | Structural error description, otherwise null |
| `_batch_id` | STRING | Batch ID supplied by the caller or generated automatically |
| `_source_filename` | STRING | Actual input basename, e.g. `orders.csv` |
| `_ingestion_timestamp` | STRING | ISO 8601 UTC timestamp ending in Z, identical across a batch |

The timestamp is deliberately an unambiguous UTC string; downstream processing
may explicitly cast it to a Spark timestamp. `ingested_schema(table)` returns
the full explicit schema. Use `read_ingested_table` for reading a published table:

```python
from pathlib import Path
from src.ingestion import read_ingested_table

batch = Path("data/raw/ingested/batch_id=day5_001").resolve()
orders = read_ingested_table(spark, batch, "orders")
```

The helper uses explicit JSON schemas and FAILFAST for damaged JSON output.
It changes the JSON parser error-column name to `_json_corrupt_record` so that
stored CSV `_corrupt_record` values remain ordinary data. It also handles local
paths with spaces and batch directory separators correctly.

JSON output has no row-order guarantee. Use `_source_record_number` when
reconstructing the source order. All original data text after the header can be
reconstructed by concatenating `_raw_record` in that order. Source files retain
the original header and optional BOM. No complete records are logged.

## Corruption and counts

Too few/many fields, blank records, malformed quotes detected by strict framing,
and Spark CSV parser errors are flagged. For a framing error, the consumed text
is retained as one recovery chunk. An unclosed quoted field at EOF may encompass
multiple physical lines; the entire chunk is retained, without inventing row
boundaries. Structural errors may have partial/null parsed fields, but their
full original text remains available. Business defects alone do not count as
structural corruption, since business columns are strings.

`manifest.json` records source filenames, SHA-256 hashes, batch timestamp, format,
and source/ingested/persisted/corrupt counts by table. Source count means logical
CSV records plus retained framing-error chunks, not physical lines. Blank data
records count as corrupt records; a header-only file has zero data records.

The source framing count must equal both the count streamed from Spark and the
count obtained by reading the persisted JSONL with Spark. A mismatch fails the
batch. The sole counts performed here are ingestion reconciliation and structural
error counts; no business aggregates or quality repairs are computed.

## Publication and failure behavior

The API is `ingest_data(config, spark, batch_id=None)`. It returns the manifest
and leaves Spark session lifecycle management to the caller. The CLI owns and
stops its session, including on failure. Batch IDs allow 1-64 letters, digits,
underscores or hyphens, starting with a letter/digit. Automatically generated IDs
combine UTC time and a random suffix. There is no overwrite option.

All four inputs must exist. Sources are snapshotted, fingerprinted and framed
before Spark actions begin. Checksums are rechecked before publication to detect
source changes during ingestion. CSV snapshots, envelopes and table outputs are
staged on the same filesystem as the destination. The completed batch, including
its manifest, is published with a directory rename only after all tables reconcile.
Failures before publication leave no visible batch and clean up temporary files;
previous batches are untouched. Source files must remain stable during ingestion.
Use one writer per batch ID; concurrent publication is not supported.

Output uses a local streaming JSONL writer over `DataFrame.toLocalIterator`,
followed by Spark readback. This avoids `collect()` and native Hadoop filesystem
writes on Windows, but it is a single-driver local sink. Memory can reach the
size of Spark's largest partition plus one CSV record; snapshots/envelopes/output
also require temporary disk space. Distributed output formats and scaling the
sink belong to a later stage.

```powershell
.\.venv\Scripts\python.exe -m src.ingestion --batch-id day5_001
.\.venv\Scripts\python.exe -m pytest -q tests/test_ingestion.py
```
