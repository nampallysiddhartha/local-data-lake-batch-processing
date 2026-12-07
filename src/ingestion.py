"""Lossless local raw ingestion using explicit PySpark CSV and JSON schemas."""
from __future__ import annotations

import argparse
import csv
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re
import shutil
from tempfile import TemporaryDirectory
from typing import Any, Mapping
from uuid import uuid4

from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

from src.utils import initialize_spark, load_config, setup_logger

# Deliberately string-typed: conversion and business validation belong to profiling.
SOURCE_COLUMNS = {
    "customers": ("customer_id", "customer_name", "email", "city", "country", "signup_date"),
    "products": ("product_id", "product_name", "category", "unit_price"),
    "orders": ("order_id", "customer_id", "order_date", "status", "currency", "total_amount"),
    "order_items": ("order_item_id", "order_id", "product_id", "quantity", "unit_price", "line_total"),
}
CSV_SCHEMAS = {
    table: StructType([StructField(name, StringType(), True) for name in columns]
                      + [StructField("_corrupt_record", StringType(), True)])
    for table, columns in SOURCE_COLUMNS.items()
}
ENVELOPE_SCHEMA = StructType([
    StructField("_raw_record", StringType(), True),
    StructField("_source_record_number", LongType(), True),
    StructField("_parse_error", StringType(), True),
])


def ingested_schema(table: str) -> StructType:
    """Explicit schema for reading published table JSONL files with Spark."""
    return StructType(CSV_SCHEMAS[table].fields + [
        StructField("_raw_record", StringType(), True),
        StructField("_source_record_number", LongType(), True),
        StructField("_parse_error", StringType(), True),
        StructField("_batch_id", StringType(), True),
        StructField("_source_filename", StringType(), True),
        StructField("_ingestion_timestamp", StringType(), True),
    ])


def read_ingested_table(spark: SparkSession, batch_directory: str | Path, table: str) -> DataFrame:
    """Read published raw records without consuming the CSV corruption column.

    Use a different JSON parser error-column name so stored _corrupt_record
    remains ordinary data rather than Spark's reserved JSON error field.
    """
    path = Path(batch_directory).resolve() / table / "records.jsonl"
    return (spark.read.schema(ingested_schema(table))
            .option("mode", "FAILFAST")
            .option("columnNameOfCorruptRecord", "_json_corrupt_record")
            .json(path.as_posix()))


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


class _CapturedLines:
    """Retain the original text consumed by each csv.reader logical record."""
    def __init__(self, stream):
        self.stream = stream
        self.parts = []

    def __iter__(self):
        return self

    def __next__(self):
        line = next(self.stream)
        self.parts.append(line)
        return line

    def take(self) -> str:
        text = "".join(self.parts)
        self.parts.clear()
        return text


def _stage_records(source: Path, envelope: Path, columns: tuple[str, ...]) -> int:
    """Frame records without business conversions; preserve malformed CSV chunks.

    Strict Python CSV framing is used solely to retain raw text and detect shape
    errors. PySpark's from_csv performs the column parsing with explicit schemas.
    """
    count = 0
    with source.open(encoding="utf-8-sig", newline="") as stream, envelope.open(
            "w", encoding="utf-8", newline="") as output:
        captured = _CapturedLines(stream)
        reader = csv.reader(captured, strict=True)
        try:
            header = next(reader)
        except (StopIteration, csv.Error) as exc:
            raise ValueError(f"Missing or invalid CSV header in {source.name}") from exc
        captured.take()
        if tuple(header) != columns:
            raise ValueError(f"Unexpected CSV header in {source.name}; expected {columns}")
        while True:
            error = None
            try:
                values = next(reader)
            except StopIteration:
                break
            except csv.Error:
                # Preserve the chunk the parser consumed, including an unclosed
                # quoted record at EOF. Never log its potentially sensitive text.
                error = "CSV framing error"
                values = []
            raw = captured.take()
            if not raw:
                raise ValueError(f"CSV framing made no progress in {source.name}")
            if error is None and len(values) != len(columns):
                error = f"Expected {len(columns)} fields; found {len(values)}"
            count += 1
            output.write(json.dumps({"_raw_record": raw, "_source_record_number": count,
                                     "_parse_error": error}, ensure_ascii=False) + "\n")
    return count


def _parse_records(spark: SparkSession, envelope: Path, table: str,
                   batch_id: str, timestamp: str) -> DataFrame:
    records = spark.read.schema(ENVELOPE_SCHEMA).json(envelope.as_posix())
    # from_csv parses one record, so its input excludes the record terminator.
    # Remove exactly one terminator, preserving quoted embedded newlines and raw text.
    csv_text = F.regexp_replace(F.col("_raw_record"), r"(?:\r\n|\r|\n)\z", "")
    parsed = records.withColumn("_parsed", F.from_csv(
        csv_text, CSV_SCHEMAS[table].simpleString(), {
            "mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record",
            "quote": '"', "escape": '"', "ignoreLeadingWhiteSpace": "false",
            "ignoreTrailingWhiteSpace": "false", "nullValue": "", "emptyValue": "",
        }))
    corrupt = (F.col("_parse_error").isNotNull()
               | F.col("_parsed").isNull()
               | F.col("_parsed._corrupt_record").isNotNull())
    return parsed.select(
        *[F.col(f"_parsed.{name}").alias(name) for name in SOURCE_COLUMNS[table]],
        F.when(corrupt, F.col("_raw_record")).alias("_corrupt_record"),
        "_raw_record", "_source_record_number",
        F.when(corrupt, F.coalesce(F.col("_parse_error"), F.lit("Spark CSV parse error")))
            .alias("_parse_error"),
        F.lit(batch_id).alias("_batch_id"),
        F.lit(f"{table}.csv").alias("_source_filename"),
        F.lit(timestamp).alias("_ingestion_timestamp"),
    )


def _write_table(frame: DataFrame, destination: Path) -> tuple[int, int]:
    """Stream rows through the local driver; avoid collect and Hadoop native writes.

    JSONL is a portable raw format. This local writer does not require Windows
    Hadoop native binaries. Memory use is bounded by Spark's largest partition.
    """
    destination.mkdir()
    count = corrupt = 0
    with (destination / "records.jsonl").open("w", encoding="utf-8", newline="") as stream:
        for row in frame.toLocalIterator():
            record = row.asDict()
            stream.write(json.dumps(record, ensure_ascii=False, allow_nan=False) + "\n")
            count += 1
            corrupt += record["_corrupt_record"] is not None
    return count, corrupt


def ingest_data(config: Mapping[str, Any], spark: SparkSession, *,
                batch_id: str | None = None) -> dict[str, Any]:
    """Ingest all four source files as a new immutable local batch.

    No deduplication, typing, business cleaning, or aggregation is performed.
    Missing/header-invalid inputs and count mismatches fail before publication.
    Existing batch IDs are never overwritten. The caller owns the Spark session.
    """
    if batch_id is None:
        batch_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "_" + uuid4().hex[:12]
    if not isinstance(batch_id, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", batch_id):
        raise ValueError("batch_id must be 1-64 letters, digits, underscores or hyphens; start with a letter/digit")
    raw = Path(config["paths"]["raw"]).resolve()
    source = raw / "source"
    destination = raw / "ingested" / f"batch_id={batch_id}"
    logger = setup_logger(__name__, config)
    if destination.exists():
        logger.error("Batch ID already exists: %s", batch_id)
        raise FileExistsError(f"Batch already exists: {batch_id}")
    inputs = {table: source / f"{table}.csv" for table in SOURCE_COLUMNS}
    missing = [path.name for path in inputs.values() if not path.is_file()]
    if missing:
        logger.error("Missing sources batch=%s files=%s", batch_id, ", ".join(missing))
        raise FileNotFoundError("Missing source CSV files: " + ", ".join(missing))
    timestamp = datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")
    destination.parent.mkdir(parents=True, exist_ok=True)
    logger.info("Starting ingestion batch=%s files=%d", batch_id, len(inputs))
    try:
        with TemporaryDirectory(prefix=".ingestion-", dir=destination.parent) as temporary:
            staging = Path(temporary)
            work = staging / "work"
            batch = staging / "batch"
            work.mkdir()
            batch.mkdir()
            summaries = {}
            # Snapshot all inputs and validate headers before any Spark actions.
            for table, original in inputs.items():
                logger.info("Validating source batch=%s table=%s", batch_id, table)
                fingerprint = _sha256(original)
                snapshot = work / original.name
                shutil.copyfile(original, snapshot)
                if _sha256(snapshot) != fingerprint or _sha256(original) != fingerprint:
                    raise RuntimeError(f"Source changed while snapshotting: {original.name}")
                envelope = work / f"{table}.jsonl"
                count = _stage_records(snapshot, envelope, SOURCE_COLUMNS[table])
                summaries[table] = {"source_filename": original.name, "source_sha256": fingerprint,
                                    "source_count": count}
            for table, summary in summaries.items():
                logger.info("Reading batch=%s table=%s source_count=%d", batch_id, table, summary["source_count"])
                frame = _parse_records(spark, work / f"{table}.jsonl", table, batch_id, timestamp)
                count, corrupt = _write_table(frame, batch / table)
                persisted = read_ingested_table(spark, batch, table).count()
                if not summary["source_count"] == count == persisted:
                    raise RuntimeError(f"Row count mismatch for {table}: source={summary['source_count']} "
                                       f"ingested={count} persisted={persisted}")
                summary.update(ingested_count=count, persisted_count=persisted, corrupt_count=corrupt)
                logger.info("Reconciled batch=%s table=%s ingested=%d corrupt=%d", batch_id, table, count, corrupt)
            for table, original in inputs.items():
                if _sha256(original) != summaries[table]["source_sha256"]:
                    raise RuntimeError(f"Source changed during ingestion: {original.name}")
            manifest = {"manifest_version": 1, "batch_id": batch_id, "ingestion_timestamp": timestamp,
                        "format": "jsonl", "tables": summaries}
            (batch / "manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
            if destination.exists():
                raise FileExistsError(f"Batch already exists: {batch_id}")
            batch.rename(destination)
    except Exception as exc:
        logger.error("Ingestion failed batch=%s error_type=%s", batch_id, type(exc).__name__)
        raise
    logger.info("Completed ingestion batch=%s tables=%d", batch_id, len(summaries))
    return manifest


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path)
    parser.add_argument("--batch-id", help="Unique batch ID; generated automatically if omitted")
    args = parser.parse_args(argv)
    spark = None
    try:
        config = load_config(args.config)
        spark = initialize_spark(config)
        result = ingest_data(config, spark, batch_id=args.batch_id)
    except Exception as exc:
        # Avoid printing raw Spark parser exceptions, which can include records.
        parser.exit(1, f"Ingestion failed ({type(exc).__name__}); check inputs, Java and logs.\n")
    finally:
        if spark is not None:
            spark.stop()
    print(f"Ingested batch {result['batch_id']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
