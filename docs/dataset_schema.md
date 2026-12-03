# Synthetic business dataset schema

The generator writes UTF-8, comma-delimited CSV files with a single header row,
LF line endings, no index column and no null/empty fields under
`data/raw/source/`. CSV quoting follows the Python standard library's default
Excel dialect. Dates use `YYYY-MM-DD`. All monetary columns represent USD with
exactly two fractional digits; read them as DECIMAL, never binary floating point.

## Tables

| File | Columns, in CSV order | Constraints |
| --- | --- | --- |
| `customers.csv` | `customer_id`, `customer_name`, `email`, `city`, `country`, `signup_date` | String PK `customer_id`; unique synthetic `example.com` email; US city/country pair; ISO signup date |
| `products.csv` | `product_id`, `product_name`, `category`, `unit_price` | String PK `product_id`; configured category; positive decimal price |
| `orders.csv` | `order_id`, `customer_id`, `order_date`, `status`, `currency`, `total_amount` | String PK `order_id`; FK to customers; ISO date; status `processing`, `shipped` or `delivered`; currency `USD`; positive decimal total |
| `order_items.csv` | `order_item_id`, `order_id`, `product_id`, `quantity`, `unit_price`, `line_total` | String PK `order_item_id`; FKs to orders/products; positive integer quantity; positive decimal price and total |

IDs are strings: `C`, `P`, `O` or `I` followed by a sequence number padded to a
minimum of 12 digits, starting at 1 per table. They are stable for the same input
configuration and generator version; the format is independent of dataset size.
This is reproducible snapshot generation, not incremental business identity:
changing sizes or settings can change relationships and attributes. Primary
keys are unique and every foreign key resolves to a generated parent row.
Each order has at least one item and contains each selected product at most once.
Customer signup dates are no later than the first allowed order date, so all
orders occur on/after signup. Configured date bounds are inclusive and fixed;
the generator never depends on today's date.

## Money

Prices are sampled uniformly in integer cents between `min_price_cents` and
`max_price_cents` inclusive. Items copy their product's catalog price.
`line_total = quantity * unit_price`; `orders.total_amount` equals the sum of
its items' line totals. All arithmetic uses integers, then serializes cents to
two-place decimal strings. There are no floats, rounding losses, discounts,
taxes, shipping charges, refunds or currency conversion. Choose a downstream
DECIMAL precision that accommodates any customized price/quantity limits.

## Size and reproducibility

`dataset_sizes.<size>` is the number of **orders**, not the total row count.
Customer and product counts are set in `generation.profiles.<size>`:

| Preset | Customers | Products | Orders | Order items |
| --- | ---: | ---: | ---: | ---: |
| small | 100 | 50 | 1,000 | 1,000–5,000 |
| medium | 10,000 | 1,000 | 100,000 | 100,000–500,000 |
| large | 100,000 | 10,000 | 1,000,000 | 1,000,000–5,000,000 |

Each order's item count is sampled within configured inclusive limits, and
quantity is sampled from 1 through `max_quantity`. Maximum items must not exceed
the product count. Counts, limits, categories, date ranges and seed are validated
before writing outputs. Use quoted ISO date strings in YAML.

A local seeded RNG is used for each of customers, products and orders. The
module does not seed or consume Python's global random generator. Identical
configuration, Python 3.11 and generator version produce identical CSV bytes,
including across output directories. Changes to the seed change sampled data.
Orders and items are streamed; memory holds only the product price catalog and
one order's selected products, rather than the entire dataset.

## Running and replacing outputs

```powershell
.\.venv\Scripts\python.exe -m src.data_generator --size small
# Explicit replacement of the four files:
.\.venv\Scripts\python.exe -m src.data_generator --size medium --overwrite
# Optional alternate configuration:
.\.venv\Scripts\python.exe -m src.data_generator --config config/settings.yaml --size small --overwrite
```

Run from the repository root. Spark and Java are not needed for generation.
The Python API is `generate_data(config, size="small", overwrite=False)` and
returns the actual row counts by table. Each preset writes to the same source
folder. Existing target files are refused by default; `--overwrite` replaces
only the four generated CSVs and leaves other files alone. Generation completes
in a temporary sibling directory before publishing with individual file
replacements. Failures during generation preserve existing outputs; filesystem
failures during publication can leave a partial set. Concurrent writers are
unsupported. Temporary output is cleaned up on normal success or exceptions.
Generated CSVs remain ignored by Git. No defects are injected and no ingestion,
cleaning, partitioning or batch processing is performed.
