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
