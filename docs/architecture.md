# Pipeline architecture

The raw-to-cleaned flow is orchestrated by `src/pipeline.py` in this fixed
order: ingestion, profiling, customer/product/order/item cleaning, then
transaction enrichment. Each stage receives the same Spark session and batch
identifier. Raw source CSVs and ingested JSONL remain immutable.

An ingested batch lives at `data/raw/ingested/batch_id=<id>`. Cleaned tables and
their quarantines live at `data/cleaned/batch_id=<id>`, enriched line
transactions at `data/cleaned/enriched/batch_id=<id>`, quality reports at
`outputs/quality/`, and orchestration reports at `outputs/pipeline/`.

The pipeline reuses an existing ingested batch on rerun and passes overwrite
only to the cleaned/enriched stage destinations when requested. This prevents
duplicate raw batches and makes the same batch path deterministic. Every
cleaning table reconciles source rows as accepted plus rejected plus duplicate
rows; duplicates are a subset of quarantine and are counted separately without
being counted again as generic rejects. Stage reports include durations, stage
order, counts, and failure logging. The pipeline does not perform incremental
cross-batch processing or create processed-layer aggregates.

Day 11 exposes the flow through `src/batch_processing.py::run_batch`, the
central engine API. It accepts configuration, Spark, batch ID, optional input
and output roots, overwrite policy, and injectable stage functions for failure
simulation. It writes `outputs/batch_processing/batch_report_<id>.json` with
running/success/failed status, UTC lifecycle times, stage durations, counts and
failure details. A failed stage raises `BatchProcessingError`; the report is
persisted as failed and no later stage runs. Existing ingested batches are
reused, while cleaned/enriched destinations can be safely overwritten for a
rerun. Incremental manifests and command-line entry points remain out of scope.
## Processed layer

The batch engine writes `processed/batch_id=<id>/` summaries from enriched transactions: daily sales, monthly revenue, product/category, customer purchases, and order-status metrics. Revenue summaries include only eligible lines; order-level status counts are deduplicated so multi-item orders count once, while orders without items remain available to status metrics.

## Parquet partitioning

`src/partitioning.py` provides reusable Snappy-compressed Parquet writes and read-back verification. Transaction-shaped data can be partitioned by `order_year` and `order_month`; dimensions and small summaries remain unpartitioned to avoid excessive directories and small files. Partitioning improves selective date reads, but output partition counts should remain proportional to data volume rather than creating one file per record.

## Incremental processing

`src/incremental.py` maintains an atomic local JSON manifest keyed by batch ID. Each entry records a source SHA-256 fingerprint and lifecycle status. A successful batch is skipped, a conflicting reuse is rejected, and failed batches remain retryable. Publication callbacks stage and validate outputs before the manifest is marked successful; no streaming or external orchestration is involved.
