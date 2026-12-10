"""Read-only customer and product cleaning for ingested batches."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any, Mapping

from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from src.ingestion import read_ingested_table
from src.utils import initialize_spark, load_config, setup_logger

CUSTOMER_REQUIRED = ("customer_id", "customer_name", "email", "signup_date")
PRODUCT_REQUIRED = ("product_id", "product_name", "category", "unit_price")
ID_PATTERN = r"^[A-Za-z][A-Za-z0-9_-]*$"
EMAIL_PATTERN = r"^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$"
DECIMAL_PATTERN = r"^[0-9]+(\\.[0-9]+)?$"


def _batch_id(directory: Path) -> str:
    manifest = directory / "manifest.json"
    if not manifest.is_file():
        raise FileNotFoundError(f"Ingestion manifest not found: {manifest}")
    value = json.loads(manifest.read_text(encoding="utf-8")).get("batch_id")
    if not isinstance(value, str) or not value:
        raise ValueError("Ingestion manifest has no valid batch_id")
    return value


def _required(columns):
    result = F.lit(True)
    for column in columns:
        result = result & F.col(column).isNotNull() & (F.trim(F.col(column)) != "")
    return result


def _reason(frame: DataFrame, valid: Any, table: str) -> DataFrame:
    required = CUSTOMER_REQUIRED if table == "customers" else PRODUCT_REQUIRED
    reason = F.when(~valid, F.lit("invalid_record"))
    for field in required:
        reason = reason.when(F.col(field).isNull() | (F.trim(F.col(field)) == ""), F.lit(f"missing_{field}"))
    key = "customer_id" if table == "customers" else "product_id"
    reason = reason.when(~F.col(key).rlike(ID_PATTERN), F.lit("invalid_identifier"))
    if table == "customers":
        reason = reason.when(~F.col("email").rlike(EMAIL_PATTERN), F.lit("invalid_email"))
        reason = reason.when(F.to_date("signup_date", "yyyy-MM-dd").isNull(), F.lit("malformed_signup_date"))
    else:
        reason = reason.when(~F.col("unit_price").rlike(DECIMAL_PATTERN), F.lit("invalid_price"))
        reason = reason.when(F.col("unit_price").cast("decimal(18,2)") < F.lit(0), F.lit("negative_price"))
    return frame.withColumn("_rejection_reason", reason)


def _customers(frame: DataFrame):
    for column in ("customer_id", "customer_name", "email", "city", "country", "signup_date"):
        frame = frame.withColumn(column, F.trim(F.col(column)))
    frame = frame.withColumn("email", F.lower(F.col("email")))
    valid = (_required(CUSTOMER_REQUIRED) & F.col("customer_id").rlike(ID_PATTERN)
             & F.col("email").rlike(EMAIL_PATTERN)
             & F.to_date("signup_date", "yyyy-MM-dd").isNotNull())
    return _reason(frame, valid, "customers")


def _products(frame: DataFrame, config: Mapping[str, Any]):
    for column in ("product_id", "product_name", "category", "unit_price"):
        frame = frame.withColumn(column, F.trim(F.col(column)))
    categories = config.get("generation", {}).get("categories", [])
    mapping = {str(value).strip().casefold(): str(value).strip() for value in categories if str(value).strip()}
    if mapping:
        category_map = F.create_map(*[item for pair in mapping.items() for item in (F.lit(pair[0]), F.lit(pair[1]))])
        frame = frame.withColumn("category", F.coalesce(category_map[F.lower(F.col("category"))], F.col("category")))
    valid = (_required(PRODUCT_REQUIRED) & F.col("product_id").rlike(ID_PATTERN)
             & F.col("unit_price").rlike(DECIMAL_PATTERN)
             & (F.col("unit_price").cast("decimal(18,2)") >= F.lit(0)))
    return _reason(frame, valid, "products")


def _orders(frame: DataFrame, customers: DataFrame):
    for column in ("order_id", "customer_id", "order_date", "status", "currency", "total_amount"):
        frame = frame.withColumn(column, F.trim(F.col(column)))
    frame = frame.withColumn("status", F.lower(F.col("status"))).withColumn("currency", F.upper(F.col("currency")))
    customer_keys = customers.select(F.col("customer_id").alias("_customer_key")).distinct()
    valid = (_required(("order_id", "customer_id", "order_date", "status", "currency", "total_amount"))
             & F.col("order_id").rlike(ID_PATTERN) & F.to_date("order_date", "yyyy-MM-dd").isNotNull()
             & F.col("status").isin("processing", "shipped", "delivered") & (F.col("currency") == "USD")
             & F.col("total_amount").rlike(DECIMAL_PATTERN)
             & (F.col("total_amount").cast("decimal(18,2)") >= F.lit(0)))
    frame = frame.join(customer_keys, frame.customer_id == customer_keys._customer_key, "left")
    valid = valid & F.col("_customer_key").isNotNull()
    reason = F.when(~valid, F.lit("invalid_record"))
    reason = reason.when(F.col("customer_id").isNull() | (F.trim(F.col("customer_id")) == ""), "missing_customer_id")
    reason = reason.when(F.col("order_id").isNull() | (F.trim(F.col("order_id")) == ""), "missing_order_id")
    reason = reason.when(~F.col("order_id").rlike(ID_PATTERN), "invalid_identifier")
    reason = reason.when(F.to_date("order_date", "yyyy-MM-dd").isNull(), "malformed_order_date")
    reason = reason.when(~F.col("status").isin("processing", "shipped", "delivered"), "invalid_status")
    reason = reason.when(F.col("currency") != "USD", "invalid_currency")
    reason = reason.when(~F.col("total_amount").rlike(DECIMAL_PATTERN), "invalid_total_amount")
    reason = reason.when(F.col("total_amount").cast("decimal(18,2)") < 0, "negative_total_amount")
    reason = reason.when(F.col("_customer_key").isNull(), "orphan_customer_key")
    return frame.drop("_customer_key").withColumn("_rejection_reason", reason)


def _items(frame: DataFrame, orders: DataFrame, products: DataFrame):
    for column in ("order_item_id", "order_id", "product_id", "quantity", "unit_price", "line_total"):
        frame = frame.withColumn(column, F.trim(F.col(column)))
    order_keys = orders.select(F.col("order_id").alias("_order_key")).distinct()
    product_keys = products.select(F.col("product_id").alias("_product_key")).distinct()
    frame = frame.join(order_keys, frame.order_id == order_keys._order_key, "left").join(product_keys, frame.product_id == product_keys._product_key, "left")
    valid = (_required(("order_item_id", "order_id", "product_id", "quantity", "unit_price", "line_total"))
             & F.col("order_item_id").rlike(ID_PATTERN) & F.col("quantity").rlike(r"^[0-9]+$")
             & (F.col("quantity").cast("long") > 0) & F.col("unit_price").rlike(DECIMAL_PATTERN)
             & F.col("line_total").rlike(DECIMAL_PATTERN)
             & (F.col("unit_price").cast("decimal(18,2)") >= 0)
             & (F.col("line_total").cast("decimal(18,2)") >= 0)
             & F.col("_order_key").isNotNull() & F.col("_product_key").isNotNull())
    reason = F.when(~valid, F.lit("invalid_record"))
    reason = reason.when(F.col("order_item_id").isNull() | (F.trim(F.col("order_item_id")) == ""), "missing_order_item_id")
    reason = reason.when(~F.col("order_item_id").rlike(ID_PATTERN), "invalid_identifier")
    reason = reason.when(~F.col("quantity").rlike(r"^[0-9]+$"), "invalid_quantity")
    reason = reason.when(F.col("quantity").cast("long") <= 0, "nonpositive_quantity")
    reason = reason.when(~F.col("unit_price").rlike(DECIMAL_PATTERN), "invalid_unit_price")
    reason = reason.when(F.col("unit_price").cast("decimal(18,2)") < 0, "negative_unit_price")
    reason = reason.when(~F.col("line_total").rlike(DECIMAL_PATTERN), "invalid_line_total")
    reason = reason.when(F.col("line_total").cast("decimal(18,2)") < 0, "negative_line_total")
    reason = reason.when(F.col("_order_key").isNull(), "orphan_order_key")
    reason = reason.when(F.col("_product_key").isNull(), "orphan_product_key")
    return frame.drop("_order_key", "_product_key").withColumn("_rejection_reason", reason)


def _deduplicate(valid: DataFrame, key: str):
    ranked = valid.withColumn("_rank", F.row_number().over(Window.partitionBy(key).orderBy(F.col("_source_record_number").asc_nulls_last())))
    winners = ranked.where(F.col("_rank") == 1).drop("_rank", "_rejection_reason")
    duplicates = ranked.where(F.col("_rank") > 1).withColumn("_rejection_reason", F.lit("duplicate_primary_key")).drop("_rank")
    return winners, duplicates


def clean_batch(config: Mapping[str, Any], spark: SparkSession, batch_directory: str | Path,
                *, output_directory: str | Path | None = None, overwrite: bool = False) -> dict[str, Any]:
    """Clean dimensions and transactions; write valid and quarantined Parquet rows."""
    batch = Path(batch_directory).expanduser().resolve()
    batch_id = _batch_id(batch)
    root = Path(output_directory).expanduser().resolve() if output_directory else Path(config["paths"]["cleaned"]).resolve()
    destination = root / f"batch_id={batch_id}"
    if destination.exists() and not overwrite:
        raise FileExistsError(f"Cleaned batch already exists: {destination}")
    logger = setup_logger(__name__, config)
    staged = root / f".cleaning-{batch_id}"
    if staged.exists():
        raise FileExistsError(f"Cleaning staging path already exists: {staged}")
    staged.mkdir(parents=True)
    summary = {"batch_id": batch_id, "tables": {}}
    try:
        for table, key, cleaner in (("customers", "customer_id", _customers), ("products", "product_id", lambda f: _products(f, config))):
            source = read_ingested_table(spark, batch, table)
            prepared = cleaner(source)
            valid = prepared.where(F.col("_rejection_reason").isNull())
            rejected = prepared.where(F.col("_rejection_reason").isNotNull())
            winners, duplicates = _deduplicate(valid, key)
            quarantine = rejected.unionByName(duplicates, allowMissingColumns=True)
            winners.write.mode("overwrite").parquet((staged / table).as_posix())
            quarantine.write.mode("overwrite").parquet((staged / "quarantine" / table).as_posix())
            source_count, valid_count, quarantine_count = source.count(), winners.count(), quarantine.count()
            if source_count != valid_count + quarantine_count:
                raise RuntimeError(f"Cleaning count mismatch for {table}")
            summary["tables"][table] = {
                "source_count": source_count, "valid_count": valid_count, "quarantine_count": quarantine_count,
                "rejection_reasons": {row["_rejection_reason"]: row["count"] for row in quarantine.groupBy("_rejection_reason").count().collect()},
            }
            logger.info("Cleaned batch=%s table=%s source=%d valid=%d quarantine=%d", batch_id, table, source_count, valid_count, quarantine_count)
        cleaned_customers = spark.read.parquet((staged / "customers").as_posix())
        cleaned_products = spark.read.parquet((staged / "products").as_posix())
        cleaned_orders = None
        for table, key, cleaner in (
            ("orders", "order_id", lambda f: _orders(f, cleaned_customers)),
            ("order_items", "order_item_id", lambda f: _items(f, cleaned_orders, cleaned_products)),
        ):
            source = read_ingested_table(spark, batch, table)
            prepared = cleaner(source)
            valid = prepared.where(F.col("_rejection_reason").isNull())
            rejected = prepared.where(F.col("_rejection_reason").isNotNull())
            winners, duplicates = _deduplicate(valid, key)
            quarantine = rejected.unionByName(duplicates, allowMissingColumns=True)
            winners.write.mode("overwrite").parquet((staged / table).as_posix())
            quarantine.write.mode("overwrite").parquet((staged / "quarantine" / table).as_posix())
            source_count, valid_count, quarantine_count = source.count(), winners.count(), quarantine.count()
            if source_count != valid_count + quarantine_count:
                raise RuntimeError(f"Cleaning count mismatch for {table}")
            summary["tables"][table] = {
                "source_count": source_count, "valid_count": valid_count, "quarantine_count": quarantine_count,
                "rejection_reasons": {row["_rejection_reason"]: row["count"] for row in quarantine.groupBy("_rejection_reason").count().collect()},
            }
            logger.info("Cleaned batch=%s table=%s source=%d valid=%d quarantine=%d", batch_id, table, source_count, valid_count, quarantine_count)
            if table == "orders":
                cleaned_orders = winners
        (staged / "cleaning_summary.json").write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        if destination.exists():
            import shutil
            shutil.rmtree(destination)
        staged.rename(destination)
    except Exception:
        import shutil
        shutil.rmtree(staged, ignore_errors=True)
        raise
    summary["output_directory"] = str(destination)
    return summary


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("batch_directory", type=Path)
    parser.add_argument("--config", type=Path)
    parser.add_argument("--output-directory", type=Path)
    parser.add_argument("--overwrite", action="store_true")
    args = parser.parse_args(argv)
    spark = None
    try:
        config = load_config(args.config)
        spark = initialize_spark(config)
        summary = clean_batch(config, spark, args.batch_directory, output_directory=args.output_directory, overwrite=args.overwrite)
    except Exception as exc:
        parser.exit(1, f"Cleaning failed ({type(exc).__name__}); check inputs and logs.\n")
    finally:
        if spark is not None:
            spark.stop()
    print(f"Cleaned customer/product records for batch {summary['batch_id']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
