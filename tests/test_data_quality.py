import csv
import json
import logging

import pytest

from src.data_quality import profile_batch
from src.data_generator import generate_data
from src.ingestion import ingest_data
from src.utils import PROJECT_ROOT, initialize_spark, load_config


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    config = load_config(PROJECT_ROOT / "config/settings.yaml",
                         project_root=tmp_path_factory.mktemp("quality-spark"))
    session = initialize_spark(config)
    yield session
    session.stop()
    logger = logging.getLogger("src.utils")
    for handler in logger.handlers[:]:
        logger.removeHandler(handler)
        handler.close()


@pytest.fixture
def batch(tmp_path, spark):
    config = load_config(PROJECT_ROOT / "config/settings.yaml", project_root=tmp_path)
    config["dataset_sizes"]["small"] = 4
    config["generation"]["profiles"]["small"] = {"customers": 3, "products": 5}
    config["generation"]["defects"]["enabled"] = True
    config["generation"]["defects"]["rates"] = {
        "missing_values": 1.0, "duplicate_keys": 1.0,
        "malformed_dates": 1.0, "negative_quantities": 1.0,
        "invalid_foreign_keys": 1.0, "inconsistent_categories": 1.0,
    }
    generate_data(config)
    batch_directory = config["paths"]["raw"] / "source"
    # Ingest the defective source into a batch with all raw values preserved.
    ingest_data(config, spark, batch_id="quality_fixture")
    return config, config["paths"]["raw"] / "ingested" / "batch_id=quality_fixture"


@pytest.mark.spark
def test_profile_reports_known_defects_without_modifying_raw(batch, spark, tmp_path):
    config, directory = batch
    source = config["paths"]["raw"] / "source"
    before = {path.name: path.read_bytes() for path in source.iterdir()}
    output = tmp_path / "outputs" / "quality"
    report = profile_batch(config, spark, directory, output_directory=output)
    assert report["batch_id"] == "quality_fixture"
    assert report["tables"]["customers"]["row_count"] == 3
    assert report["tables"]["products"]["row_count"] == 5
    assert report["tables"]["orders"]["row_count"] == 4
    assert report["tables"]["order_items"]["row_count"] > 0
    assert report["tables"]["customers"]["null_counts"]["email"] == 3
    assert report["tables"]["customers"]["duplicate_primary_key_count"] == 2
    assert report["tables"]["customers"]["malformed_date_counts"]["signup_date"] == 3
    assert report["tables"]["products"]["inconsistent_category_counts"]["category"]["invalid_count"] == 5
    assert report["tables"]["order_items"]["invalid_numeric_counts"]["quantity"] == 0
    assert report["tables"]["order_items"]["negative_quantity_count"] == 13
    assert report["foreign_key_checks"]["orders.customer_id -> customers.customer_id"]["valid"] is False
    assert report["foreign_key_checks"]["order_items.product_id -> products.product_id"]["valid"] is False
    path = output / "quality_report_quality_fixture.json"
    assert json.loads(path.read_text(encoding="utf-8")) == report
    assert before == {path.name: path.read_bytes() for path in source.iterdir()}


@pytest.mark.spark
def test_clean_profile_has_zero_quality_findings(batch, spark, tmp_path):
    config, _ = batch
    config["paths"]["raw"] = tmp_path / "clean-data" / "raw"
    config["generation"]["defects"]["enabled"] = False
    generate_data(config)
    ingest_data(config, spark, batch_id="clean_quality")
    directory = config["paths"]["raw"] / "ingested" / "batch_id=clean_quality"
    report = profile_batch(config, spark, directory, output_directory=tmp_path / "quality")
    assert all(value == 0 for value in report["tables"]["customers"]["null_counts"].values())
    assert all(table["duplicate_primary_key_count"] == 0 for table in report["tables"].values())
    assert all(not check["valid"] is False for check in report["foreign_key_checks"].values())


@pytest.mark.spark
def test_missing_batch_fails_without_report(batch, spark, tmp_path):
    config, directory = batch
    with pytest.raises(FileNotFoundError):
        profile_batch(config, spark, directory / "missing", output_directory=tmp_path / "quality")
    assert not list((tmp_path / "quality").glob("*.json"))

