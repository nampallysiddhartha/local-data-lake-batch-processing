"""Central raw-to-cleaned batch processing engine; no incremental manifests."""
from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import time
from typing import Any, Callable, Mapping

from pyspark.sql import SparkSession

from src.data_quality import profile_batch
from src.enrichment import enrich_batch
from src.ingestion import ingest_data
from src.processed import process_batch
from src.transformation import clean_batch
from src.utils import setup_logger

STAGE_ORDER = ("ingestion", "profiling", "cleaning", "enrichment", "processed")


class BatchProcessingError(RuntimeError):
    """A stage failed; the batch is incomplete."""


def _utc() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _counts(cleaned: Mapping[str, Any]) -> dict[str, int]:
    tables = cleaned.get("tables", {})
    accepted = sum(int(value.get("valid_count", 0)) for value in tables.values())
    duplicates = sum(int(value.get("rejection_reasons", {}).get("duplicate_primary_key", 0)) for value in tables.values())
    rejected = sum(int(value.get("quarantine_count", 0)) - int(value.get("rejection_reasons", {}).get("duplicate_primary_key", 0)) for value in tables.values())
    source = sum(int(value.get("source_count", 0)) for value in tables.values())
    if accepted + rejected + duplicates != source:
        raise BatchProcessingError("accepted + rejected + duplicate counts do not reconcile")
    return {"accepted": accepted, "rejected": rejected, "duplicates": duplicates, "source": source}


def run_batch(config: Mapping[str, Any], spark: SparkSession, *, batch_id: str,
              input_path: str | Path | None = None, output_path: str | Path | None = None,
              overwrite: bool = False, stages: Mapping[str, Callable[..., Any]] | None = None) -> dict[str, Any]:
    """Run ingestion, profiling, cleaning and enrichment in a fixed order.

    ``stages`` permits failure simulation or wrappers in tests. It does not
    change the order, lifecycle status, or failure propagation rules.
    """
    logger = setup_logger(__name__, config)
    raw_root = Path(input_path).expanduser().resolve() if input_path else Path(config["paths"]["raw"]).resolve()
    clean_root = Path(output_path).expanduser().resolve() if output_path else Path(config["paths"]["cleaned"]).resolve()
    ingested = raw_root / "ingested" / f"batch_id={batch_id}"
    report_root = clean_root.parent / "outputs" / "batch_processing"
    report_root.mkdir(parents=True, exist_ok=True)
    report_path = report_root / f"batch_report_{batch_id}.json"
    report: dict[str, Any] = {"engine_version": 1, "batch_id": batch_id, "status": "running", "started_at": _utc(), "completed_at": None, "stage_order": list(STAGE_ORDER), "stages": [], "counts": None, "input_path": str(raw_root), "output_path": str(clean_root)}
    impl = {"ingestion": ingest_data, "profiling": profile_batch, "cleaning": clean_batch, "enrichment": enrich_batch, "processed": process_batch}
    if stages:
        impl.update(stages)

    def save() -> None:
        report_path.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    save()
    try:
        if ingested.exists() and (ingested / "manifest.json").is_file():
            ingestion = json.loads((ingested / "manifest.json").read_text(encoding="utf-8"))
            report["stages"].append({"stage": "ingestion", "status": "reused", "duration_seconds": 0.0})
        else:
            started = time.perf_counter()
            ingestion = impl["ingestion"](config, spark, batch_id=batch_id)
            report["stages"].append({"stage": "ingestion", "status": "success", "duration_seconds": round(time.perf_counter() - started, 6), "counts": ingestion.get("tables", {})})
        started = time.perf_counter()
        quality = impl["profiling"](config, spark, ingested)
        report["stages"].append({"stage": "profiling", "status": "success", "duration_seconds": round(time.perf_counter() - started, 6), "counts": {table: value.get("row_count", 0) for table, value in quality.get("tables", {}).items()}})
        started = time.perf_counter()
        cleaned = impl["cleaning"](config, spark, ingested, output_directory=clean_root, overwrite=overwrite)
        report["stages"].append({"stage": "cleaning", "status": "success", "duration_seconds": round(time.perf_counter() - started, 6), "counts": _counts(cleaned)})
        started = time.perf_counter()
        enriched = impl["enrichment"](config, spark, cleaned["output_directory"], output_directory=clean_root / "enriched", overwrite=overwrite)
        report["stages"].append({"stage": "enrichment", "status": "success", "duration_seconds": round(time.perf_counter() - started, 6), "counts": {"enriched_rows": enriched.get("enriched_rows", 0)}})
        processed = None
        if stages is None or "processed" in stages:
            started = time.perf_counter()
            processed = impl["processed"](config, spark, enriched["output_directory"], cleaned_batch=cleaned["output_directory"], output_directory=clean_root.parent / "processed", overwrite=overwrite)
            report["stages"].append({"stage": "processed", "status": "success", "duration_seconds": round(time.perf_counter() - started, 6), "counts": processed.get("outputs", {})})
        report.update({"status": "success", "completed_at": _utc(), "counts": _counts(cleaned), "ingestion": ingestion, "quality": quality, "cleaning": cleaned, "enrichment": enriched, "processed": processed})
        save()
        logger.info("Batch completed successfully batch=%s", batch_id)
        return report
    except Exception as exc:
        report.update({"status": "failed", "completed_at": _utc(), "failure": {"type": type(exc).__name__, "message": str(exc)}})
        save()
        logger.error("Batch failed batch=%s completed_stages=%d error_type=%s", batch_id, len(report["stages"]), type(exc).__name__)
        raise BatchProcessingError(f"Batch {batch_id} failed") from exc
