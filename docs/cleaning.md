# Customer and product cleaning

`src/transformation.py` cleans only `customers` and `products` from an ingested
batch. Orders and order items are not read or changed. Run it with a local Spark
environment that supports Parquet writes:

```powershell
.\.venv\Scripts\python.exe -m src.transformation data/raw/ingested/batch_id=day5_20261207
```

Valid rows are written as Parquet under `data/cleaned/batch_id=<id>/customers`
and `products`. Rejected rows are retained under `quarantine/<table>` with
`_rejection_reason`, batch ID, source record number, and ingestion metadata.
`cleaning_summary.json` records source, valid, quarantine, and reason counts.
Existing destinations require `--overwrite`.

The cleaner trims all customer/product text and lowercases customer email. It
normalizes product categories case-insensitively using configured canonical
categories. Required fields are nonblank; identifiers must match the stable ID
pattern; customer email and signup date must be valid; product prices must be
unsigned decimal text and nonnegative. Rejection reasons identify missing
fields, invalid identifiers, invalid email, malformed date, invalid price, or
negative price.

Valid duplicate primary keys are resolved by keeping the lowest
`_source_record_number`. Later rows are quarantined as
`duplicate_primary_key`. Counts reconcile as `source = valid + quarantine`; no
rows are deleted from the source batch.
