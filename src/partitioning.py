"""Reusable, conservative Parquet partitioning helpers."""
from __future__ import annotations

from pathlib import Path
from typing import Iterable, Mapping

from pyspark.sql import DataFrame, SparkSession


def write_partitioned(frame: DataFrame, output: str | Path, *, partition_columns: Iterable[str] = ("order_year", "order_month"), config: Mapping | None = None, overwrite: bool = False) -> dict:
    """Write a DataFrame with validated Hive-style partitions and compression.

    Partition columns are retained in the logical schema and discovered by
    Spark when the output is read. Small dimensions and summaries should use
    ``partition_columns=()`` to avoid unnecessary directories and small files.
    """
    columns = tuple(partition_columns)
    missing = set(columns) - set(frame.columns)
    if missing:
        raise ValueError(f"Partition columns missing from dataset: {sorted(missing)}")
    destination = Path(output).expanduser().resolve()
    destination.parent.mkdir(parents=True, exist_ok=True)
    writer = frame.write.option("compression", "snappy")
    if config:
        spark_options = config.get("spark", {}).get("config", {})
        compression = spark_options.get("spark.sql.parquet.compression.codec")
        if compression:
            writer = writer.option("compression", str(compression))
    if overwrite:
        writer = writer.mode("overwrite")
    elif destination.exists():
        raise FileExistsError(f"Output already exists: {destination}")
    if columns:
        writer.partitionBy(*columns).parquet(destination.as_posix())
    else:
        writer.parquet(destination.as_posix())
    return {"output": str(destination), "partition_columns": list(columns), "row_count": frame.count(), "schema": frame.schema.json()}


def verify_partitioned_output(spark: SparkSession, output: str | Path, *, expected_count: int | None = None, partition_columns: Iterable[str] = ()) -> dict:
    """Read an output back and verify count and discovered partition columns."""
    destination = Path(output).expanduser().resolve()
    if not destination.is_dir():
        raise FileNotFoundError(f"Parquet output not found: {destination}")
    frame = spark.read.parquet(destination.as_posix())
    actual = frame.count()
    if expected_count is not None and actual != expected_count:
        raise ValueError(f"Parquet row count changed: expected {expected_count}, got {actual}")
    missing = set(partition_columns) - set(frame.columns)
    if missing:
        raise ValueError(f"Partition columns were not discovered: {sorted(missing)}")
    return {"output": str(destination), "row_count": actual, "columns": frame.columns, "schema": frame.schema.json()}


def partition_transactions(frame: DataFrame, output: str | Path, *, config: Mapping | None = None, overwrite: bool = False) -> dict:
    """Partition enriched transactions by year and month."""
    return write_partitioned(frame, output, partition_columns=("order_year", "order_month"), config=config, overwrite=overwrite)
