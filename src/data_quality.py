"""Read-only PySpark data quality profiling for an ingested batch."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any, Mapping

from pyspark.sql import DataFrame, SparkSession, functions as F

from src.ingestion import SOURCE_COLUMNS, read_ingested_table
from src.utils import initialize_spark, load_config, setup_logger

TABLES = tuple(SOURCE_COLUMNS)
PRIMARY_KEYS = {
    "customers": "customer_id", "products": "product_id",
    "orders": "order_id", "order_items": "order_item_id",
}
DATE_RULES = {"customers": ("signup_date",), "orders": ("order_date",)}
NUMERIC_RULES = {
    "products": ("unit_price",),
    "orders": ("total_amount",),
    "order_items": ("quantity", "unit_price", "line_total"),
}
CATEGORY_RULES = {"products": {"category": ("Electronics", "Home", "Clothing", "Books", "Sports")}}


def _require_batch(batch_directory: str | Path) -> tuple[Path, dict[str, Any]]:
    directory = Path(batch_directory).expanduser().resolve()
    manifest_path = directory / "manifest.json"
    if not directory.is_dir() or not manifest_path.is_file():
        raise FileNotFoundError(f"Ingested batch or manifest not found: {directory}")
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ValueError(f"Invalid ingestion manifest: {manifest_path}") from exc
    batch_id = manifest.get("batch_id")
    if not isinstance(batch_id, str) or not batch_id:
        raise ValueError("Ingestion manifest has no valid batch_id")
    missing = [table for table in TABLES if not (directory / table / "records.jsonl").is_file()]
    if missing:
        raise FileNotFoundError(f"Batch is missing table records: {', '.join(missing)}")
    return directory, manifest


def _null_count(frame: DataFrame, column: str) -> int:
    return frame.where(F.col(column).isNull() | (F.trim(F.col(column)) == "")).count()


def _invalid_date_count(frame: DataFrame, column: str) -> int:
    return frame.where(
        F.col(column).isNotNull() & (F.trim(F.col(column)) != "")
        & F.to_date(F.col(column), "yyyy-MM-dd").isNull()
    ).count()


def _invalid_numeric_count(frame: DataFrame, column: str, integral: bool = False) -> int:
    pattern = r"^[+-]?[0-9]+$" if integral else r"^[+-]?[0-9]+(\\.[0-9]+)?$"
    return frame.where(
        F.col(column).isNotNull() & (F.trim(F.col(column)) != "")
        & (~F.trim(F.col(column)).rlike(pattern))
    ).count()


def _duplicate_key_count(frame: DataFrame, key: str) -> int:
    return frame.where(F.col(key).isNotNull() & (F.trim(F.col(key)) != "")).count() - frame.select(key).where(
        F.col(key).isNotNull() & (F.trim(F.col(key)) != "")
    ).distinct().count()


def _profile_table(frame: DataFrame, table: str) -> dict[str, Any]:
    row_count = frame.count()
    primary_key = PRIMARY_KEYS[table]
    null_counts = {column: _null_count(frame, column) for column in SOURCE_COLUMNS[table]}
    dates = {column: _invalid_date_count(frame, column) for column in DATE_RULES.get(table, ())}
    numbers = {
        column: _invalid_numeric_count(frame, column, column == "quantity")
        for column in NUMERIC_RULES.get(table, ())
    }
    negative_quantities = 0
    if table == "order_items":
        negative_quantities = frame.where(F.trim(F.col("quantity")).rlike(r"^-[0-9]+$")).count()
    categories = {}
    for column, allowed in CATEGORY_RULES.get(table, {}).items():
        categories[column] = {
            "invalid_count": frame.where(
                F.col(column).isNotNull() & (F.trim(F.col(column)) != "")
                & (~F.col(column).isin(list(allowed)))
            ).count(),
            "allowed_values": list(allowed),
        }
    return {
        "row_count": row_count,
        "null_counts": null_counts,
        "primary_key": primary_key,
        "duplicate_primary_key_count": _duplicate_key_count(frame, primary_key),
        "malformed_date_counts": dates,
        "invalid_numeric_counts": numbers,
        "negative_quantity_count": negative_quantities,
        "inconsistent_category_counts": categories,
        "corrupt_record_count": frame.where(F.col("_corrupt_record").isNotNull()).count(),
    }


def _foreign_keys(frames: Mapping[str, DataFrame]) -> dict[str, Any]:
    checks = {
        "orders.customer_id -> customers.customer_id": ("orders", "customer_id", "customers", "customer_id"),
        "order_items.order_id -> orders.order_id": ("order_items", "order_id", "orders", "order_id"),
        "order_items.product_id -> products.product_id": ("order_items", "product_id", "products", "product_id"),
    }
    result = {}
    for name, (child, child_key, parent, parent_key) in checks.items():
        child_values = frames[child].select(child_key).where(
            F.col(child_key).isNotNull() & (F.trim(F.col(child_key)) != "")
        ).distinct()
        parent_values = frames[parent].select(parent_key).where(
            F.col(parent_key).isNotNull() & (F.trim(F.col(parent_key)) != "")
        ).distinct()
        orphan_count = child_values.join(parent_values, child_values[child_key] == parent_values[parent_key], "left_anti").count()
        result[name] = {
            "child_table": child, "child_column": child_key,
            "parent_table": parent, "parent_column": parent_key,
            "distinct_child_key_count": child_values.count(),
            "orphan_distinct_key_count": orphan_count,
            "valid": orphan_count == 0,
        }
    return result


def profile_batch(config: Mapping[str, Any], spark: SparkSession,
                  batch_directory: str | Path, *,
                  output_directory: str | Path | None = None) -> dict[str, Any]:
    """Profile a batch without changing any raw or ingested record."""
    directory, manifest = _require_batch(batch_directory)
    batch_id = manifest["batch_id"]
    logger = setup_logger(__name__, config)
    logger.info("Starting quality profile batch=%s", batch_id)
    frames = {table: read_ingested_table(spark, directory, table).cache() for table in TABLES}
    try:
        tables = {}
        for table, frame in frames.items():
            tables[table] = _profile_table(frame, table)
            logger.info("Profiled batch=%s table=%s rows=%d", batch_id, table, tables[table]["row_count"])
        report = {
            "report_version": 1,
            "batch_id": batch_id,
            "ingestion_timestamp": manifest.get("ingestion_timestamp"),
            "profiled_at": datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z"),
            "batch_directory": str(directory),
            "tables": tables,
            "foreign_key_checks": _foreign_keys(frames),
        }
    finally:
        for frame in frames.values():
            frame.unpersist()
    destination = (Path(output_directory) if output_directory
                   else Path(config["paths"]["raw"]).parent.parent / "outputs" / "quality")
    destination = destination.expanduser().resolve()
    destination.mkdir(parents=True, exist_ok=True)
    report_path = destination / f"quality_report_{batch_id}.json"
    report_path.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    logger.info("Completed quality profile batch=%s report=%s", batch_id, report_path)
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("batch_directory", type=Path)
    parser.add_argument("--config", type=Path)
    parser.add_argument("--output-directory", type=Path)
    args = parser.parse_args(argv)
    spark = None
    try:
        config = load_config(args.config)
        spark = initialize_spark(config)
        report = profile_batch(config, spark, args.batch_directory, output_directory=args.output_directory)
    except Exception as exc:
        parser.exit(1, f"Quality profiling failed ({type(exc).__name__}); check inputs and logs.\n")
    finally:
        if spark is not None:
            spark.stop()
    print(f"Wrote quality report for batch {report['batch_id']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
