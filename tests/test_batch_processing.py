import json

import pytest

from src.batch_processing import BatchProcessingError, run_batch
from src.utils import PROJECT_ROOT, load_config


def _config(tmp_path):
    return load_config(PROJECT_ROOT / "config/settings.yaml", project_root=tmp_path)


def _stubs(cleaned_path, calls, fail=None):
    def ingest(config, spark, batch_id):
        calls.append("ingestion")
        return {"batch_id": batch_id, "tables": {}}
    def profile(config, spark, batch):
        calls.append("profiling")
        if fail == "profiling": raise ValueError("profile fixture failure")
        return {"batch_id": "fixture", "tables": {}}
    def clean(config, spark, batch, **kwargs):
        calls.append("cleaning")
        if fail == "cleaning": raise ValueError("clean fixture failure")
        return {"batch_id": "fixture", "output_directory": str(cleaned_path), "tables": {
            name: {"source_count": 2, "valid_count": 1, "quarantine_count": 1,
                   "rejection_reasons": {"duplicate_primary_key": 1}}
            for name in ("customers", "products", "orders", "order_items")}}
    def enrich(config, spark, batch, **kwargs):
        calls.append("enrichment")
        return {"batch_id": "fixture", "enriched_rows": 1}
    return {"ingestion": ingest, "profiling": profile, "cleaning": clean, "enrichment": enrich}


def test_success_records_all_stages_counts_and_status(tmp_path):
    config = _config(tmp_path)
    calls = []
    report = run_batch(config, object(), batch_id="fixture", output_path=tmp_path / "cleaned", stages=_stubs(tmp_path / "cleaned" / "batch_id=fixture", calls))
    assert calls == ["ingestion", "profiling", "cleaning", "enrichment"]
    assert report["status"] == "success"
    assert report["counts"] == {"accepted": 4, "rejected": 0, "duplicates": 4, "source": 8}
    saved = json.loads((tmp_path / "outputs" / "batch_processing" / "batch_report_fixture.json").read_text())
    assert saved["status"] == "success"
    assert all(stage["duration_seconds"] >= 0 for stage in saved["stages"])


@pytest.mark.parametrize("failed_stage", ["profiling", "cleaning"])
def test_failure_is_propagated_and_never_marked_success(tmp_path, failed_stage):
    config = _config(tmp_path)
    calls = []
    with pytest.raises(BatchProcessingError, match="failed"):
        run_batch(config, object(), batch_id="failed", output_path=tmp_path / "cleaned", stages=_stubs(tmp_path / "cleaned" / "batch_id=failed", calls, failed_stage))
    saved = json.loads((tmp_path / "outputs" / "batch_processing" / "batch_report_failed.json").read_text())
    assert saved["status"] == "failed"
    assert saved["completed_at"]
    assert saved["failure"]["type"] == "ValueError"
    assert "enrichment" not in calls
