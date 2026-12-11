# Transaction enrichment

`src/enrichment.py` joins cleaned customers, products, orders and order items
into one row per order item. It does not aggregate, enrich with external data,
or create processed-layer KPIs.

```powershell
.\.venv\Scripts\python.exe -m src.enrichment data/cleaned/batch_id=day8_batch
```

The output is Parquet under `data/cleaned/enriched/batch_id=<id>/` with an
`enrichment_summary.json`. Before joining, every dimension and transaction key
is checked for uniqueness. The final row count must equal the cleaned
`order_items` count, preventing accidental many-to-many multiplication.

Each row contains the joined customer/product/order fields plus `line_revenue`,
computed as Decimal quantity multiplied by Decimal unit price, `order_year`,
`order_month`, `is_cancelled`, and `revenue_eligible`. Cancellation recognizes
`cancelled`, `canceled`, and `cancel` case-insensitively. Revenue eligibility
requires a noncancelled order, a valid order date, positive quantity,
nonnegative unit price, and USD currency. No totals or aggregates are emitted.
