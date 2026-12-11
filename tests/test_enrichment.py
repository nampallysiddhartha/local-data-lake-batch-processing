import json
import logging

import pytest

from src.enrichment import enrich_batch
from src.data_generator import generate_data
from src.ingestion import ingest_data
from src.transformation import clean_batch
from src.utils import PROJECT_ROOT, initialize_spark, load_config


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    config = load_config(PROJECT_ROOT / "config/settings.yaml", project_root=tmp_path_factory.mktemp("enrich-spark"))
    session = initialize_spark(config)
    yield session
    session.stop()
    logger = logging.getLogger("src.utils")
    for handler in logger.handlers[:]:
        logger.removeHandler(handler)
        handler.close()


@pytest.mark.spark
def test_enrichment_expected_values_and_one_to_one_cardinality(spark, tmp_path):
    config = load_config(PROJECT_ROOT / "config/settings.yaml", project_root=tmp_path)
    config["dataset_sizes"]["small"] = 2
    config["generation"]["profiles"]["small"] = {"customers": 2, "products": 2}
    config["generation"]["max_items_per_order"] = 1
    generate_data(config)
    raw_batch = config["paths"]["raw"] / "source"
    ingest_data(config, spark, batch_id="enrich_fixture")
    ingested = config["paths"]["raw"] / "ingested" / "batch_id=enrich_fixture"
    cleaned = tmp_path / "cleaned"
    clean_batch(config, spark, ingested, output_directory=cleaned)
    cleaned_batch = cleaned / "batch_id=enrich_fixture"
    report = enrich_batch(config, spark, cleaned_batch, output_directory=tmp_path / "enriched")
    assert report["input_order_items"] == report["enriched_rows"]
    frame = spark.read.parquet((tmp_path / "enriched" / "batch_id=enrich_fixture").as_posix())
    assert frame.count() == report["enriched_rows"]
    assert {"line_revenue", "order_year", "order_month", "is_cancelled", "revenue_eligible"}.issubset(frame.columns)
    row = frame.select("quantity", "unit_price", "line_revenue", "order_year", "order_month", "revenue_eligible").first()
    assert row.line_revenue == row.quantity * row.unit_price
    assert row.order_year == 2024 and 1 <= row.order_month <= 12
    assert row.revenue_eligible is True
    assert json.loads((tmp_path / "enriched" / "batch_id=enrich_fixture" / "enrichment_summary.json").read_text())["enriched_rows"] == report["enriched_rows"]


@pytest.mark.spark
def test_enrichment_rejects_duplicate_dimension_keys(spark, tmp_path):
    config = load_config(PROJECT_ROOT / "config/settings.yaml", project_root=tmp_path)
    config["dataset_sizes"]["small"] = 1
    config["generation"]["profiles"]["small"] = {"customers": 1, "products": 1}
    config["generation"]["max_items_per_order"] = 1
    generate_data(config)
    ingest_data(config, spark, batch_id="duplicate_dimension")
    ingested = config["paths"]["raw"] / "ingested" / "batch_id=duplicate_dimension"
    cleaned = tmp_path / "cleaned"
    clean_batch(config, spark, ingested, output_directory=cleaned)
    customers = spark.read.parquet((cleaned / "batch_id=duplicate_dimension" / "customers").as_posix())
    duplicate = customers.unionByName(customers)
    duplicate.write.mode("overwrite").parquet((cleaned / "batch_id=duplicate_dimension" / "customers").as_posix())
    with pytest.raises(ValueError, match="duplicate join key"):
        enrich_batch(config, spark, cleaned / "batch_id=duplicate_dimension", output_directory=tmp_path / "enriched")

