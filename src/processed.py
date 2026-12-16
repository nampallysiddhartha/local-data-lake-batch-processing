"""Business aggregations for the processed layer."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Mapping

from pyspark.sql import DataFrame, SparkSession, functions as F

from src.utils import setup_logger


def _read(spark: SparkSession, root: Path, name: str) -> DataFrame:
    path = root / name
    if not path.is_dir():
        raise FileNotFoundError(f"Dataset not found: {path}")
    return spark.read.parquet(path.as_posix())


def process_batch(config: Mapping[str, Any], spark: SparkSession,
                  enriched_batch: str | Path, *, cleaned_batch: str | Path | None = None,
                  output_directory: str | Path | None = None, overwrite: bool = False) -> dict[str, Any]:
    """Write daily, monthly, product/category, customer and status summaries."""
    enriched_root = Path(enriched_batch).expanduser().resolve()
    summary_path = enriched_root / "enrichment_summary.json"
    if not summary_path.is_file():
        raise FileNotFoundError(f"Enrichment summary not found: {summary_path}")
    batch_id = json.loads(summary_path.read_text(encoding="utf-8"))["batch_id"]
    tx = spark.read.parquet(enriched_root.as_posix())
    required = {"order_id", "order_item_id", "customer_id", "product_id", "category", "order_date", "status", "quantity", "line_revenue", "revenue_eligible", "is_cancelled"}
    missing = required - set(tx.columns)
    if missing:
        raise ValueError(f"Enriched data missing columns: {sorted(missing)}")
    eligible = tx.where(F.col("revenue_eligible") == True)
    day = tx.withColumn("order_day", F.to_date("order_date"))
    daily = (eligible.withColumn("order_day", F.to_date("order_date"))
             .groupBy("order_day").agg(F.sum("line_revenue").cast("decimal(20,2)").alias("revenue"),
                 F.countDistinct("order_id").alias("distinct_order_count"), F.sum("quantity").alias("units_sold")))
    monthly = (eligible.withColumn("order_month", F.date_format(F.to_date("order_date"), "yyyy-MM"))
               .groupBy("order_month").agg(F.sum("line_revenue").cast("decimal(20,2)").alias("revenue"), F.countDistinct("order_id").alias("distinct_order_count"), F.sum("quantity").alias("units_sold")))
    category = (eligible.groupBy("product_id", "category").agg(F.sum("line_revenue").cast("decimal(20,2)").alias("revenue"), F.countDistinct("order_id").alias("distinct_order_count"), F.sum("quantity").alias("units_sold")))
    customer = (eligible.groupBy("customer_id").agg(F.sum("line_revenue").cast("decimal(20,2)").alias("revenue"), F.countDistinct("order_id").alias("distinct_order_count"), F.sum("quantity").alias("units_sold"))
                .withColumn("average_order_value", (F.col("revenue") / F.col("distinct_order_count")).cast("decimal(20,2)")))
    # One row per order prevents multi-item orders from inflating status metrics.
    order_status = (tx.groupBy("order_id").agg(F.first("status", ignorenulls=True).alias("status"), F.max(F.col("is_cancelled").cast("int")).alias("is_cancelled"))
                    .groupBy("status").agg(F.count("order_id").alias("order_count"), F.sum("is_cancelled").alias("cancelled_order_count")))
    if cleaned_batch:
        orders = _read(spark, Path(cleaned_batch).expanduser().resolve(), "orders")
        order_status = (orders.select("order_id", "status")
                        .withColumn("is_cancelled", F.lower(F.trim("status")).isin("cancelled", "canceled", "cancel").cast("int"))
                        .groupBy("status").agg(F.count("order_id").alias("order_count"), F.sum("is_cancelled").alias("cancelled_order_count")))
    root = Path(output_directory).expanduser().resolve() if output_directory else Path(config["paths"]["processed"]).resolve()
    destination = root / f"batch_id={batch_id}"
    if destination.exists() and not overwrite:
        raise FileExistsError(f"Processed batch already exists: {destination}")
    staged = root / f".processed-{batch_id}"; staged.mkdir(parents=True, exist_ok=True)
    outputs = {"daily_sales": daily, "monthly_revenue": monthly, "product_category_summary": category, "customer_purchase_summary": customer, "order_status_metrics": order_status}
    try:
        for name, frame in outputs.items(): frame.write.mode("overwrite").parquet((staged / name).as_posix())
        report = {"batch_id": batch_id, "input_rows": tx.count(), "outputs": {k: v.count() for k, v in outputs.items()}}
        (staged / "processing_summary.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        if destination.exists():
            import shutil; shutil.rmtree(destination)
        staged.rename(destination)
    except Exception:
        import shutil; shutil.rmtree(staged, ignore_errors=True); raise
    setup_logger(__name__, config).info("Processed batch=%s input_rows=%d", batch_id, report["input_rows"])
    report["output_directory"] = str(destination); return report
