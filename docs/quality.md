# Data quality profiling

`src/data_quality.py` profiles an immutable ingested batch with PySpark. It
never writes under `data/raw` and never changes source records.

```powershell
.\.venv\Scripts\python.exe -m src.data_quality data/raw/ingested/batch_id=day5_20261207
```

Reports are written to `outputs/quality/quality_report_<batch_id>.json` by
default. Use `--output-directory` to select another report directory. Reports
include batch metadata, per-table metrics, and foreign-key checks.

Each table reports row count, null/blank counts for every business column,
duplicate primary-key count, malformed ISO date counts, invalid numeric counts,
category violations, negative quantity count, and retained structural corrupt
record count. Business values remain strings; profiling performs validation
expressions only and does not convert, repair, deduplicate, or aggregate data.

Dates must parse as `yyyy-MM-dd`. Quantity accepts signed integer text; prices
and totals accept signed decimal text. Negative quantities are reported
separately because they are numeric text that violates the expected domain.
Categories are compared exactly, including case and surrounding whitespace, to
`Electronics`, `Home`, `Clothing`, `Books`, and `Sports` for `products.category`.

Foreign-key checks use distinct nonblank child keys and left-anti joins:

| Child | Parent |
| --- | --- |
| `orders.customer_id` | `customers.customer_id` |
| `order_items.order_id` | `orders.order_id` |
| `order_items.product_id` | `products.product_id` |

Each check includes distinct child-key count, orphan distinct-key count, and a
`valid` boolean. Orphan rows are reported and retained.

The report is a derived artifact and can be regenerated from the unchanged raw
batch. `profiled_at` is the only time-varying field and is an ISO UTC timestamp.
