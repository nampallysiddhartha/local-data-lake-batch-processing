"""Raw-to-cleaned batch pipeline orchestration (no cross-batch incrementality)."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import time
from typing import Any, Mapping

from pyspark.sql import SparkSession

from src.data_quality import profile_batch
from src.enrichment import enrich_batch
from src.ingestion import ingest_data
from src.transformation import clean_batch
from src.utils import initialize_spark, load_config, setup_logger


def run_pipeline(config: Mapping[str, Any], spark: SparkSession, *,
                 batch_id: str, size: str = "small", overwrite: bool = False,
                 quality_output: str | Path | None = None) -> dict[str, Any]:
    """Run ingestion, profiling, cleaning and enrichment in fixed stage order."""
    logger = setup_logger(__name__, config)
    raw = Path(config["paths"]["raw"]).resolve()
    ingested = raw / "ingested" / f"batch_id={batch_id}"
    stages: list[dict[str, Any]] = []

    def stage(name: str, function, *args, **kwargs):
        started_at = datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")
        started = time.perf_counter()
        logger.info("Pipeline stage started batch=%s stage=%s", batch_id, name)
        try:
            result = function(*args, **kwargs)
        except Exception as exc:
            logger.error("Pipeline stage failed batch=%s stage=%s error_type=%s", batch_id, name, type(exc).__name__)
            raise
        duration = round(time.perf_counter() - started, 6)
        stages.append({"stage": name, "started_at": started_at, "duration_seconds": duration})
        logger.info("Pipeline stage completed batch=%s stage=%s duration_seconds=%.6f", batch_id, name, duration)
        return result

    if ingested.exists():
        if not overwrite:
            logger.info("Reusing existing ingested batch=%s", batch_id)
        ingestion = json.loads((ingested / "manifest.json").read_text(encoding="utf-8"))
        stages.append({"stage": "ingestion", "started_at": None, "duration_seconds": 0.0, "reused": True})
    else:
        ingestion = stage("ingestion", ingest_data, config, spark, batch_id=batch_id)
    quality = stage("profiling", profile_batch, config, spark, ingested, output_directory=quality_output)
    cleaned = stage("cleaning", clean_batch, config, spark, ingested,
                    overwrite=overwrite)
    enriched = stage("enrichment", enrich_batch, config, spark,
                     cleaned["output_directory"], overwrite=overwrite)
    cleaning_tables = cleaned["tables"]
    accepted = sum(table["valid_count"] for table in cleaning_tables.values())
    duplicate_count = sum(table["rejection_reasons"].get("duplicate_primary_key", 0)
                          for table in cleaning_tables.values())
    rejected = sum(table["quarantine_count"] - table["rejection_reasons"].get("duplicate_primary_key", 0)
                   for table in cleaning_tables.values())
    expected = sum(table["source_count"] for table in cleaning_tables.values())
    if accepted + rejected + duplicate_count != expected:
        raise RuntimeError("Pipeline accepted/rejected/duplicate counts do not reconcile")
    report = {
        "pipeline_version": 1, "batch_id": batch_id, "size": size,
        "started_at": stages[0].get("started_at") if stages else None,
        "completed_at": datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z"),
        "stage_order": [stage["stage"] for stage in stages], "stages": stages,
        "ingested": ingestion, "quality_report": quality,
        "cleaned": cleaned, "enriched": enriched,
        "reconciliation": {"accepted": accepted, "rejected": rejected,
                            "duplicates": duplicate_count, "source_records": expected},
    }
    output = Path(config["paths"]["cleaned"]).resolve().parent / "outputs" / "pipeline"
    output.mkdir(parents=True, exist_ok=True)
    (output / f"pipeline_report_{batch_id}.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--size", choices=("small", "medium", "large"), default="small")
    parser.add_argument("--config", type=Path)
    parser.add_argument("--overwrite", action="store_true")
    args = parser.parse_args(argv)
    spark = None
    try:
        config = load_config(args.config)
        spark = initialize_spark(config)
        report = run_pipeline(config, spark, batch_id=args.batch_id, size=args.size, overwrite=args.overwrite)
    except Exception as exc:
        parser.exit(1, f"Pipeline failed ({type(exc).__name__}); check logs and stage outputs.\n")
    finally:
        if spark is not None:
            spark.stop()
    print(f"Completed pipeline batch {report['batch_id']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
