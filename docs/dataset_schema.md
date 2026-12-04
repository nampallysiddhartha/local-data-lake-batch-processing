# Synthetic business dataset schema

The generator writes UTF-8, comma-delimited CSV files with a single header row,
LF line endings and no index column under
`data/raw/source/`. CSV quoting follows the Python standard library's default
Excel dialect. In clean mode there are no null/empty fields. Dates use `YYYY-MM-DD`. All monetary columns represent USD with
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
the four generated CSVs and their generation summary and leaves other files alone. Generation completes
in a temporary sibling directory before publishing with individual file
replacements. Failures during generation preserve existing outputs; filesystem
failures during publication can leave a partial set. Concurrent writers are
unsupported. Temporary output is cleaned up on normal success or exceptions.
Generated outputs remain ignored by Git. Clean mode is the default. Optional
defect simulation is described below; no ingestion, cleaning, partitioning or
batch processing is performed.

## Defect simulation (Day 4)

The constraints above describe **clean mode**. `generation.defects.enabled`
defaults to false. Enable it in YAML or select a mode explicitly:

```powershell
.\.venv\Scripts\python.exe -m src.data_generator --size small --mode defective --overwrite
.\.venv\Scripts\python.exe -m src.data_generator --size small --mode clean --overwrite
```

The Python API also accepts `mode="clean"` or `mode="defective"`; omitting it
uses the YAML flag. Explicit clean mode ignores the configured probabilities
for injection and preserves clean CSV contents. Old configs without a defects
section continue to generate clean data. All supplied rates are validated even
when clean mode is selected. Unspecified rates default to zero.

Rates in `generation.defects.rates` are independent probabilities in [0, 1] per
eligible row, not exact percentages or fractions of the whole dataset:

| Rate key | Eligible fields | Mutation |
| --- | --- | --- |
| `missing_values` | Customers: email; products: product_name; orders: status; order items: unit_price | Empty CSV field |
| `duplicate_keys` | Primary key in all tables, excluding each table's first row | Replace the key with that table's first key |
| `malformed_dates` | Customers: signup_date; orders: order_date | `not-a-date` |
| `negative_quantities` | Order items: quantity | Negate the positive quantity |
| `invalid_foreign_keys` | Orders: customer_id; order items: product_id | `INVALID_<table>_<row number>`, outside generated ID namespaces |
| `inconsistent_categories` | Products: category | Swap case and pad with spaces; ensure the result is outside configured categories |

Each defect uses a separate seeded random stream per table, independent from
clean generation and other defect types. Enabling a different defect does not
change existing selection decisions. Fields are distinct, so combined defects
do not overwrite one another. Rows can receive multiple defects. Row counts and
CSV headers never change. Duplicate injection mutates keys rather than adding
rows: rate 1 produces N-1 excess duplicate keys in a table of N rows, with the
first row retained as an anchor. A one-row table cannot receive that defect.
Rate 1 affects every eligible row; rate 0 affects none. Intermediate rates may
produce zero events in small tables, so inspect actual counts.

`generation_summary.json` is written beside the CSVs in both modes. It contains
summary version, size, mode, seed, configured rates, row counts, per-table
eligible counts, actual injected counts and totals by defect. Clean mode reports
zero injections while retaining configured rates and eligible counts. Counts
measure direct field mutations in persisted rows, not unique affected records,
a quality scan, or estimated counts derived from rates. Secondary effects are
not counted: duplicated parent keys can leave orphan references, and negative
quantities deliberately retain the original positive line totals/order totals.
No repair or recalculation is performed. The summary has no timestamps or output
paths, making it reproducible along with the CSVs for fixed inputs.

The generator stages clean CSVs, streams a defect pass one table at a time, and
stages the summary before publishing all five files with individual replacements.
Existing output protection also covers a summary-only destination. Injection
failures preserve prior outputs; publication is still not a multi-file atomic
transaction. The defect pass uses bounded row memory. Logs contain row counts
and aggregate defect counts, never full records or datasets. Clean and defective
modes use the same destination, so `--overwrite` explicitly replaces the previous
snapshot. Run tests using:

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests/test_defects.py
```
