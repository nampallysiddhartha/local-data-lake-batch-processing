# Order and order-item cleaning

Day 8 extends `src/transformation.py` to clean `orders` and `order_items` after
customer and product dimensions are cleaned. No enrichment, sales totals, or
other KPIs are calculated.

Orders are trimmed, statuses lowercased, currency uppercased, and validated for
stable IDs, ISO dates, allowed statuses (`processing`, `shipped`, `delivered`),
USD currency, nonnegative decimal totals, and cleaned customer foreign keys.
Items are trimmed and validated for stable IDs, positive integer quantities,
nonnegative decimal prices/totals, cleaned order keys, and cleaned product
keys. Invalid rows are written to the table's quarantine Parquet directory with
explicit reasons such as `malformed_order_date`, `invalid_status`,
`negative_unit_price`, `orphan_order_key`, or `orphan_product_key`.

Duplicate order and item keys keep the lowest `_source_record_number`; later
rows are quarantined as `duplicate_primary_key`. Every table reconciles
`source_count = valid_count + quarantine_count`. Raw ingested JSONL and source
CSV files remain unchanged. Cleaned outputs are written under
`data/cleaned/batch_id=<id>/orders` and `order_items`, with quarantines under
`quarantine/orders` and `quarantine/order_items`.
