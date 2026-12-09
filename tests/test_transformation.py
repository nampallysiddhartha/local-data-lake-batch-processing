import json
import logging

import pytest

from src.data_generator import generate_data
from src.ingestion import ingest_data
from src.transformation import clean_batch
from src.utils import PROJECT_ROOT, initialize_spark, load_config


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    config = load_config(PROJECT_ROOT / "config/settings.yaml", project_root=tmp_path_factory.mktemp("clean-spark"))
    session = initialize_spark(config)
    yield session
    session.stop()
    logger = logging.getLogger("src.utils")
    for handler in logger.handlers[:]:
        logger.removeHandler(handler)
        handler.close()


@pytest.fixture
def fixture_batch(tmp_path, spark):
    config = load_config(PROJECT_ROOT / "config/settings.yaml", project_root=tmp_path)
    config["dataset_sizes"]["small"] = 5
    config["generation"]["profiles"]["small"] = {"customers": 3, "products": 3}
    config["generation"]["max_items_per_order"] = 3
    config["generation"]["defects"]["enabled"] = True
    config["generation"]["defects"]["rates"] = dict.fromkeys(config["generation"]["defects"]["rates"], 0.0)
    generate_data(config)
    source = config["paths"]["raw"] / "source"
    # Customer: whitespace, duplicate key and invalid email/date.
    (source / "customers.csv").write_text(
        "customer_id,customer_name,email,city,country,signup_date\n"
        " C1 , Alice , ALICE@EXAMPLE.COM , New York , US ,2024-01-01\n"
        "C1,Bob,bad-email,Austin,US,not-a-date\n"
        ",Missing,missing@example.com,Austin,US,2024-01-01\n", encoding="utf-8")
    (source / "products.csv").write_text(
        "product_id,product_name,category,unit_price\n"
        " P1 , Widget , electronics ,10.00\n"
        "P1,Later,HOME,-2.50\n"
        "P2,No Price,Books,bad\n"
        "P3,Good, unknown ,5.00\n", encoding="utf-8")
    ingest_data(config, spark, batch_id="clean_fixture")
    return config, config["paths"]["raw"] / "ingested" / "batch_id=clean_fixture"


@pytest.mark.spark
def test_cleaning_parquet_and_quarantine(fixture_batch, spark, tmp_path):
    config, batch = fixture_batch
    source_snapshot = {p.name: p.read_bytes() for p in (config["paths"]["raw"] / "source").iterdir()}
    summary = clean_batch(config, spark, batch, output_directory=tmp_path / "cleaned")
    assert summary["tables"]["customers"]["source_count"] == 3
    assert summary["tables"]["customers"]["valid_count"] == 1
    assert summary["tables"]["customers"]["quarantine_count"] == 2
    assert summary["tables"]["products"]["source_count"] == 4
    assert summary["tables"]["products"]["valid_count"] == 2
    assert summary["tables"]["products"]["quarantine_count"] == 2
    root = tmp_path / "cleaned" / "batch_id=clean_fixture"
    customers = spark.read.parquet((root / "customers").as_posix()).collect()
    products = spark.read.parquet((root / "products").as_posix()).collect()
    assert customers[0].customer_id == "C1"
    assert customers[0].email == "alice@example.com"
    assert products[0].category == "Electronics"
    assert {row.product_id for row in products} == {"P1", "P3"}
    quarantined = spark.read.parquet((root / "quarantine" / "customers").as_posix())
    assert {row._rejection_reason for row in quarantined.select("_rejection_reason").collect()} == {"duplicate_primary_key", "invalid_email"}
    product_reasons = {row._rejection_reason for row in spark.read.parquet((root / "quarantine" / "products").as_posix()).select("_rejection_reason").collect()}
    assert product_reasons == {"negative_price", "invalid_price"}
    assert source_snapshot == {p.name: p.read_bytes() for p in (config["paths"]["raw"] / "source").iterdir()}
    assert json.loads((root / "cleaning_summary.json").read_text())["batch_id"] == "clean_fixture"


@pytest.mark.spark
def test_duplicate_tie_breaker_is_source_record_order(fixture_batch, spark, tmp_path):
    config, batch = fixture_batch
    summary = clean_batch(config, spark, batch, output_directory=tmp_path / "cleaned")
    row = spark.read.parquet((tmp_path / "cleaned" / "batch_id=clean_fixture" / "customers").as_posix()).first()
    assert row.customer_name == "Alice"
    assert summary["tables"]["customers"]["rejection_reasons"]["duplicate_primary_key"] == 1


@pytest.mark.spark
def test_cleaning_refuses_existing_output_without_overwrite(fixture_batch, spark, tmp_path):
    config, batch = fixture_batch
    output = tmp_path / "cleaned"
    clean_batch(config, spark, batch, output_directory=output)
    with pytest.raises(FileExistsError):
        clean_batch(config, spark, batch, output_directory=output)


def test_missing_manifest_fails(fixture_batch, spark, tmp_path):
    config, batch = fixture_batch
    with pytest.raises(FileNotFoundError):
        clean_batch(config, spark, tmp_path / "missing")
