import json

from src import pipeline
from src.utils import load_config
from src.utils import PROJECT_ROOT


def test_pipeline_stage_order_and_reconciliation(tmp_path, monkeypatch):
    config = load_config(PROJECT_ROOT / "config/settings.yaml", project_root=tmp_path)
    raw_batch = config["paths"]["raw"] / "ingested" / "batch_id=fixture"
    raw_batch.mkdir(parents=True)
    (raw_batch / "manifest.json").write_text(json.dumps({"batch_id": "fixture"}))
    cleaned = tmp_path / "cleaned" / "batch_id=fixture"
    cleaned.mkdir(parents=True)
    calls = []
    monkeypatch.setattr(pipeline, "profile_batch", lambda *a, **k: calls.append("profiling") or {"batch_id": "fixture"})
    monkeypatch.setattr(pipeline, "clean_batch", lambda *a, **k: calls.append("cleaning") or {
        "batch_id": "fixture", "output_directory": str(cleaned),
        "tables": {name: {"source_count": 3, "valid_count": 2, "quarantine_count": 1,
                           "rejection_reasons": {"duplicate_primary_key": 1}} for name in ("customers", "products", "orders", "order_items")},
    })
    monkeypatch.setattr(pipeline, "enrich_batch", lambda *a, **k: calls.append("enrichment") or {"batch_id": "fixture", "enriched_rows": 2})
    report = pipeline.run_pipeline(config, object(), batch_id="fixture", overwrite=True)
    assert calls == ["profiling", "cleaning", "enrichment"]
    assert [stage["stage"] for stage in report["stages"]] == ["ingestion", "profiling", "cleaning", "enrichment"]
    assert report["reconciliation"] == {"accepted": 8, "rejected": 0, "duplicates": 4, "source_records": 12}
    assert (tmp_path / "outputs" / "pipeline" / "pipeline_report_fixture.json").is_file()


def test_pipeline_reuses_existing_ingestion_on_rerun(tmp_path, monkeypatch):
    config = load_config(PROJECT_ROOT / "config/settings.yaml", project_root=tmp_path)
    raw_batch = config["paths"]["raw"] / "ingested" / "batch_id=rerun"
    raw_batch.mkdir(parents=True)
    (raw_batch / "manifest.json").write_text(json.dumps({"batch_id": "rerun"}))
    cleaned = tmp_path / "cleaned" / "batch_id=rerun"
    cleaned.mkdir(parents=True)
    monkeypatch.setattr(pipeline, "profile_batch", lambda *a, **k: {"batch_id": "rerun"})
    monkeypatch.setattr(pipeline, "clean_batch", lambda *a, **k: {"batch_id": "rerun", "output_directory": str(cleaned), "tables": {name: {"source_count": 1, "valid_count": 1, "quarantine_count": 0, "rejection_reasons": {}} for name in ("customers", "products", "orders", "order_items")}})
    monkeypatch.setattr(pipeline, "enrich_batch", lambda *a, **k: {"batch_id": "rerun", "enriched_rows": 1})
    first = pipeline.run_pipeline(config, object(), batch_id="rerun")
    second = pipeline.run_pipeline(config, object(), batch_id="rerun", overwrite=True)
    assert first["stage_order"] == second["stage_order"]
