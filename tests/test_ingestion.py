"""Exercise real Spark ingestion and verify lossless records and batch safety."""
from collections import Counter
import csv
from datetime import datetime
import hashlib
import json
import logging

import pytest
from pyspark.sql.types import StringType

from src import ingestion
from src.data_generator import generate_data
from src.ingestion import SOURCE_COLUMNS, CSV_SCHEMAS, ingest_data, read_ingested_table
from src.utils import PROJECT_ROOT, initialize_spark, load_config


@pytest.fixture
def config(tmp_path):
    settings = load_config(PROJECT_ROOT / "config/settings.yaml", project_root=tmp_path)
    settings["dataset_sizes"]["small"] = 4
    settings["generation"]["profiles"]["small"] = {"customers": 3, "products": 5}
    yield settings
    for name in ("src.ingestion", "src.data_generator"):
        logger = logging.getLogger(name)
        for handler in logger.handlers[:]:
            logger.removeHandler(handler)
            handler.close()


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    root = tmp_path_factory.mktemp("ingestion-spark")
    settings = load_config(PROJECT_ROOT / "config/settings.yaml", project_root=root)
    session = initialize_spark(settings)
    yield session
    session.stop()
    logger = logging.getLogger("src.utils")
    for handler in logger.handlers[:]:
        logger.removeHandler(handler)
        handler.close()


def make_source(config, rows=None):
    source = config["paths"]["raw"] / "source"
    source.mkdir(parents=True)
    for table, columns in SOURCE_COLUMNS.items():
        with (source / f"{table}.csv").open("w", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream, lineterminator="\n")
            writer.writerow(columns)
            writer.writerows((rows or {}).get(table, []))
    return source


def batch_path(config, batch_id):
    return config["paths"]["raw"] / "ingested" / f"batch_id={batch_id}"


def read_table(config, batch_id, table):
    path = batch_path(config, batch_id) / table / "records.jsonl"
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


@pytest.mark.parametrize("table", SOURCE_COLUMNS)
def test_missing_file_fails_before_spark_or_publication(config, table):
    source = make_source(config)
    (source / f"{table}.csv").unlink()
    with pytest.raises(FileNotFoundError, match=f"{table}.csv"):
        ingest_data(config, None, batch_id="missing")
    assert not batch_path(config, "missing").exists()


@pytest.mark.parametrize("batch_id", ["", "../escape", "a/b", "a\\b", "has space", "a" * 65, 7])
def test_invalid_batch_id(config, batch_id):
    with pytest.raises(ValueError, match="batch_id"):
        ingest_data(config, None, batch_id=batch_id)


@pytest.mark.parametrize("content", ["", "bad,header\n", '"unterminated\n'])
def test_invalid_header_fails_before_spark(config, content):
    source = make_source(config)
    (source / "products.csv").write_text(content)
    with pytest.raises(ValueError, match="header"):
        ingest_data(config, None, batch_id="header")
    assert not batch_path(config, "header").exists()
    assert not list((config["paths"]["raw"] / "ingested").glob(".ingestion-*"))


@pytest.mark.spark
@pytest.mark.parametrize("line_ending", ["LF", "CRLF", "no-final-newline"])
def test_clean_ingestion_preserves_source_and_values(config, spark, line_ending):
    expected = generate_data(config)
    source = config["paths"]["raw"] / "source"
    for path in source.glob("*.csv"):
        content = path.read_bytes()
        if line_ending == "CRLF":
            content = content.replace(b"\n", b"\r\n")
        elif line_ending == "no-final-newline":
            content = content.removesuffix(b"\n")
        path.write_bytes(content)
    original = {p.name: p.read_bytes() for p in source.iterdir()}
    result = ingest_data(config, spark, batch_id="clean_001")
    assert result == json.loads((batch_path(config, "clean_001") / "manifest.json").read_text())
    assert original == {p.name: p.read_bytes() for p in source.iterdir()}
    for table, count in expected.items():
        summary = result["tables"][table]
        assert summary["source_count"] == summary["ingested_count"] == summary["persisted_count"] == count
        assert summary["corrupt_count"] == 0
        assert summary["source_sha256"] == hashlib.sha256(original[f"{table}.csv"]).hexdigest()
        with (source / f"{table}.csv").open(encoding="utf-8", newline="") as stream:
            source_rows = list(csv.DictReader(stream))
        rows = sorted(read_table(config, "clean_001", table), key=lambda r: r["_source_record_number"])
        assert [{k: row[k] for k in SOURCE_COLUMNS[table]} for row in rows] == source_rows
        assert all(isinstance(field.dataType, StringType) for field in CSV_SCHEMAS[table])
        for row in rows:
            assert row["_batch_id"] == "clean_001"
            assert row["_source_filename"] == f"{table}.csv"
            assert row["_ingestion_timestamp"] == result["ingestion_timestamp"]
            assert datetime.fromisoformat(row["_ingestion_timestamp"].replace("Z", "+00:00")).tzinfo is not None
            assert row["_parse_error"] is None
        loaded = read_ingested_table(spark, batch_path(config, "clean_001"), table)
        assert loaded.count() == count
    before = (batch_path(config, "clean_001") / "manifest.json").read_bytes()
    with pytest.raises(FileExistsError):
        ingest_data(config, spark, batch_id="clean_001")
    assert (batch_path(config, "clean_001") / "manifest.json").read_bytes() == before
    log = (config["paths"]["logs"] / "application.log").read_text()
    assert "Completed ingestion" in log and "Reconciled" in log
    assert "@example.com" not in log


@pytest.mark.spark
def test_malformed_and_multiline_records_are_retained(config, spark):
    source = make_source(config, {
        "customers": [("C1", 'A, "quoted"\nname', "", " New York ", "US", "not-a-date")],
        "products": [("P1", "product", "  bOOKS  ", "bad-money")],
        "orders": [("O1", "INVALID_CUSTOMER", "2024-02-30", "pending", "USD", "bad-total\n")],
        "order_items": [("I1", "O1", "INVALID_PRODUCT", "-3", "0.29", "0.87"),
                        ("I1", "O1", "INVALID_PRODUCT", "not-an-int", "", "0.87")],
    })
    with (source / "products.csv").open("a", newline="") as stream:
        stream.write('P2,too,few\nP3,too,many,1.00,EXTRA\n\n"unterminated\nremaining text\n')
    original = {p.name: p.read_bytes() for p in source.iterdir()}
    result = ingest_data(config, spark, batch_id="malformed")
    assert {p.name: p.read_bytes() for p in source.iterdir()} == original
    customers = read_table(config, "malformed", "customers")
    assert customers[0]["customer_name"] == 'A, "quoted"\nname'
    assert customers[0]["signup_date"] == "not-a-date"
    assert customers[0]["city"] == " New York "
    assert customers[0]["email"] is None  # raw CSV retains the empty token
    assert customers[0]["_corrupt_record"] is None
    products = sorted(read_table(config, "malformed", "products"), key=lambda r: r["_source_record_number"])
    assert len(products) == 5
    assert result["tables"]["products"]["corrupt_count"] == 4
    assert products[0]["category"] == "  bOOKS  "
    assert products[0]["unit_price"] == "bad-money"
    assert all(row["_corrupt_record"] == row["_raw_record"] for row in products[1:])
    loaded = read_ingested_table(spark, batch_path(config, "malformed"), "products").collect()
    assert sum(row._corrupt_record is not None for row in loaded) == 4
    assert all(row._corrupt_record == row._raw_record for row in loaded if row._parse_error)
    assert "EXTRA" in products[2]["_raw_record"]
    assert products[3]["_raw_record"] == "\n"
    assert products[4]["_raw_record"] == '"unterminated\nremaining text\n'
    # Reconstruction proves no source content was skipped after the header.
    data_text = original["products.csv"].decode().split("\n", 1)[1]
    assert "".join(row["_raw_record"] for row in products) == data_text
    items = read_table(config, "malformed", "order_items")
    assert Counter(row["order_item_id"] for row in items) == {"I1": 2}
    assert {row["quantity"] for row in items} == {"-3", "not-an-int"}
    assert all(row["product_id"] == "INVALID_PRODUCT" for row in items)
    assert read_table(config, "malformed", "orders")[0]["order_date"] == "2024-02-30"
    assert read_table(config, "malformed", "orders")[0]["total_amount"] == "bad-total\n"


@pytest.mark.spark
def test_header_only_files_and_auto_batch_id(config, spark):
    make_source(config)
    result = ingest_data(config, spark)
    assert batch_path(config, result["batch_id"]).is_dir()
    assert all(t["source_count"] == t["ingested_count"] == t["persisted_count"] == 0
               for t in result["tables"].values())


@pytest.mark.spark
def test_persisted_count_mismatch_rolls_back(config, spark, monkeypatch):
    make_source(config, {"customers": [("C1", "Name", "mail", "city", "US", "bad-date")]})
    original = ingestion._write_table
    def truncate(frame, destination):
        count, corrupt = original(frame, destination)
        (destination / "records.jsonl").write_text("")
        return count, corrupt
    monkeypatch.setattr(ingestion, "_write_table", truncate)
    with pytest.raises(RuntimeError, match="Row count mismatch"):
        ingest_data(config, spark, batch_id="mismatch")
    assert not batch_path(config, "mismatch").exists()
    assert not list(batch_path(config, "mismatch").parent.glob(".ingestion-*"))


@pytest.mark.spark
def test_source_change_rolls_back(config, spark, monkeypatch):
    source = make_source(config)
    original = ingestion._write_table
    def change(frame, destination):
        result = original(frame, destination)
        if destination.name == "order_items":
            with (source / "customers.csv").open("a") as stream:
                stream.write("changed\n")
        return result
    monkeypatch.setattr(ingestion, "_write_table", change)
    with pytest.raises(RuntimeError, match="Source changed during ingestion"):
        ingest_data(config, spark, batch_id="changed")
    assert not batch_path(config, "changed").exists()


def test_cli_stops_spark_on_error(config, monkeypatch, capsys):
    class FakeSpark:
        stopped = False
        def stop(self):
            self.stopped = True
    session = FakeSpark()
    monkeypatch.setattr(ingestion, "load_config", lambda path: config)
    monkeypatch.setattr(ingestion, "initialize_spark", lambda config: session)
    with pytest.raises(SystemExit) as error:
        ingestion.main(["--batch-id", "missing"])
    assert error.value.code == 1
    assert session.stopped
    assert "FileNotFoundError" in capsys.readouterr().err


@pytest.mark.spark
def test_published_batches_remain_readable_with_spaces(config, spark):
    config["paths"]["raw"] = config["paths"]["raw"] / "space and unicode \u00e9"
    make_source(config, {"products": [("P1", "A product", "Books", "1.00")]})
    result = ingest_data(config, spark, batch_id="spaces")
    row = read_ingested_table(spark, batch_path(config, "spaces"), "products").first()
    assert row.product_name == "A product"
    assert result["tables"]["products"]["persisted_count"] == 1
