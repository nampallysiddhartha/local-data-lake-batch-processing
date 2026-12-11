"""Join cleaned transactions and dimensions into enriched line transactions."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any, Mapping

from pyspark.sql import DataFrame, SparkSession, functions as F

from src.utils import initialize_spark, load_config, setup_logger


def _manifest(batch: Path) -> str:
    path = batch / "cleaning_summary.json"
    if not path.is_file():
        raise FileNotFoundError(f"Cleaned batch summary not found: {path}")
    value = json.loads(path.read_text(encoding="utf-8")).get("batch_id")
    if not isinstance(value, str) or not value:
        raise ValueError("Cleaned batch has no valid batch_id")
    return value


def _read(spark: SparkSession, batch: Path, table: str) -> DataFrame:
    path = batch / table
    if not path.is_dir():
        raise FileNotFoundError(f"Cleaned table not found: {path}")
    return spark.read.parquet(path.as_posix())


def _assert_unique(frame: DataFrame, key: str, label: str) -> None:
    duplicate = frame.groupBy(key).count().where(F.col("count") > 1).limit(1).count()
    if duplicate:
        raise ValueError(f"{label} has duplicate join key: {key}")


def enrich_batch(config: Mapping[str, Any], spark: SparkSession,
                 cleaned_batch: str | Path, *,
                 output_directory: str | Path | None = None,
                 overwrite: bool = False) -> dict[str, Any]:
    """Create one enriched row per cleaned order item; never aggregate."""
    batch = Path(cleaned_batch).expanduser().resolve()
    batch_id = _manifest(batch)
    customers = _read(spark, batch, "customers")
    products = _read(spark, batch, "products")
    orders = _read(spark, batch, "orders")
    items = _read(spark, batch, "order_items")
    for frame, key, label in ((customers, "customer_id", "customers"),
                              (products, "product_id", "products"),
                              (orders, "order_id", "orders"),
                              (items, "order_item_id", "order_items")):
        _assert_unique(frame, key, label)
    expected = items.count()
    customer_count, product_count, order_count = customers.count(), products.count(), orders.count()
    if expected == 0:
        raise ValueError("Cannot enrich a batch with no order items")
    logger = setup_logger(__name__, config)
    # Select only dimension columns needed downstream to prevent accidental
    # duplicate names and make join cardinality explicit.
    customer_dim = customers.select("customer_id", "customer_name", "email", "city", "country")
    product_dim = products.select("product_id", "product_name", "category")
    order_dim = orders.select("order_id", "customer_id", "order_date", "status", "currency")
    joined = items.join(order_dim, "order_id", "inner").join(customer_dim, "customer_id", "inner").join(product_dim, "product_id", "inner")
    actual = joined.count()
    if actual != expected:
        raise ValueError(f"Join cardinality changed: order_items={expected}, enriched={actual}")
    order_date = F.to_date("order_date", "yyyy-MM-dd")
    quantity = F.col("quantity").cast("decimal(18,0)")
    unit_price = F.col("unit_price").cast("decimal(18,2)")
    canceled = F.lower(F.trim(F.col("status"))).isin("cancelled", "canceled", "cancel")
    valid_date = order_date.isNotNull()
    valid_amounts = quantity > 0
    enriched = (joined
        .withColumn("order_year", F.year(order_date))
        .withColumn("order_month", F.month(order_date))
        .withColumn("line_revenue", (quantity * unit_price).cast("decimal(20,2)"))
        .withColumn("is_cancelled", canceled)
        .withColumn("revenue_eligible", (~canceled) & valid_date & valid_amounts & (unit_price >= 0)
                    & F.col("currency").eqNullSafe(F.lit("USD"))))
    root = Path(output_directory).expanduser().resolve() if output_directory else Path(config["paths"]["cleaned"]).resolve() / "enriched"
    destination = root / f"batch_id={batch_id}"
    if destination.exists() and not overwrite:
        raise FileExistsError(f"Enriched batch already exists: {destination}")
    staged = root / f".enrich-{batch_id}"
    if staged.exists():
        raise FileExistsError(f"Enrichment staging path already exists: {staged}")
    staged.mkdir(parents=True)
    try:
        enriched.write.mode("overwrite").parquet(staged.as_posix())
        report = {"batch_id": batch_id, "input_order_items": expected,
                  "customers": customer_count, "products": product_count,
                  "orders": order_count, "enriched_rows": actual,
                  "cancelled_rows": enriched.where(F.col("is_cancelled")).count(),
                  "revenue_eligible_rows": enriched.where(F.col("revenue_eligible")).count()}
        (staged / "enrichment_summary.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        if destination.exists():
            import shutil
            shutil.rmtree(destination)
        staged.rename(destination)
    except Exception:
        import shutil
        shutil.rmtree(staged, ignore_errors=True)
        raise
    logger.info("Enriched batch=%s rows=%d eligible=%d", batch_id, actual, report["revenue_eligible_rows"])
    report["output_directory"] = str(destination)
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cleaned_batch", type=Path)
    parser.add_argument("--config", type=Path)
    parser.add_argument("--output-directory", type=Path)
    parser.add_argument("--overwrite", action="store_true")
    args = parser.parse_args(argv)
    spark = None
    try:
        config = load_config(args.config)
        spark = initialize_spark(config)
        report = enrich_batch(config, spark, args.cleaned_batch,
                              output_directory=args.output_directory, overwrite=args.overwrite)
    except Exception as exc:
        parser.exit(1, f"Enrichment failed ({type(exc).__name__}); check inputs and logs.\n")
    finally:
        if spark is not None:
            spark.stop()
    print(f"Enriched batch {report['batch_id']} with {report['enriched_rows']} rows")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
