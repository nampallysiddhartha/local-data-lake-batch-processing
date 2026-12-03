"""Verify business constraints independently by reading the emitted CSV files."""
from collections import Counter, defaultdict
import csv
from datetime import date
from decimal import Decimal
import logging
import random
import re

import pytest

from src import data_generator
from src.data_generator import generate_data
from src.utils import PROJECT_ROOT, load_config


@pytest.fixture
def config(tmp_path):
    settings = load_config(PROJECT_ROOT / "config/settings.yaml", project_root=tmp_path)
    yield settings
    logger = logging.getLogger("src.data_generator")
    for handler in logger.handlers[:]:
        logger.removeHandler(handler)
        handler.close()


def read_tables(config):
    result = {}
    for table in ("customers", "products", "orders", "order_items"):
        path = config["paths"]["raw"] / "source" / f"{table}.csv"
        with path.open(encoding="utf-8", newline="") as stream:
            reader = csv.DictReader(stream)
            assert tuple(reader.fieldnames) == data_generator.HEADERS[table]
            result[table] = list(reader)
    return result


def snapshot(config):
    source = config["paths"]["raw"] / "source"
    return {path.name: path.read_bytes() for path in source.glob("*.csv")}


def test_default_small_dataset_business_integrity(config):
    counts = generate_data(config)
    tables = read_tables(config)
    assert counts["customers"] == 100
    assert counts["products"] == 50
    assert counts["orders"] == 1000
    assert counts == {name: len(rows) for name, rows in tables.items()}
    assert 1000 <= counts["order_items"] <= 5000
    for table, rows in tables.items():
        key = {"customers": "customer_id", "products": "product_id",
               "orders": "order_id", "order_items": "order_item_id"}[table]
        keys = [row[key] for row in rows]
        assert len(set(keys)) == len(keys)
        assert all(all(value not in (None, "") for value in row.values()) for row in rows)

    customers = {row["customer_id"]: row for row in tables["customers"]}
    products = {row["product_id"]: row for row in tables["products"]}
    orders = {row["order_id"]: row for row in tables["orders"]}
    assert len({row["email"] for row in customers.values()}) == len(customers)
    for row in customers.values():
        assert date(2023, 1, 1) <= date.fromisoformat(row["signup_date"]) <= date(2024, 1, 1)
        assert row["email"].endswith("@example.com")
    for row in products.values():
        assert row["category"] in config["generation"]["categories"]
        assert Decimal("1.00") <= Decimal(row["unit_price"]) <= Decimal("1000.00")
    totals = defaultdict(lambda: Decimal("0.00"))
    items_per_order = Counter()
    pairs = set()
    for row in tables["order_items"]:
        assert row["order_id"] in orders
        assert row["product_id"] in products
        pair = (row["order_id"], row["product_id"])
        assert pair not in pairs
        pairs.add(pair)
        quantity = int(row["quantity"])
        assert 1 <= quantity <= 10
        assert row["unit_price"] == products[row["product_id"]]["unit_price"]
        assert Decimal(row["line_total"]) == Decimal(row["unit_price"]) * quantity
        totals[row["order_id"]] += Decimal(row["line_total"])
        items_per_order[row["order_id"]] += 1
    for row in orders.values():
        assert row["customer_id"] in customers
        order_date = date.fromisoformat(row["order_date"])
        assert date(2024, 1, 1) <= order_date <= date(2024, 12, 31)
        assert date.fromisoformat(customers[row["customer_id"]]["signup_date"]) <= order_date
        assert row["status"] in {"processing", "shipped", "delivered"}
        assert row["currency"] == "USD"
        assert 1 <= items_per_order[row["order_id"]] <= 5
        assert Decimal(row["total_amount"]) == totals[row["order_id"]]
    for table, columns in {"products": ("unit_price",), "orders": ("total_amount",),
                           "order_items": ("unit_price", "line_total")}.items():
        assert all(re.fullmatch(r"\d+\.\d{2}", row[column])
                   for row in tables[table] for column in columns)


def test_reproducible_bytes_without_global_random_side_effects(config):
    state = random.getstate()
    generate_data(config)
    first = snapshot(config)
    generate_data(config, overwrite=True)
    assert snapshot(config) == first
    assert random.getstate() == state
    for content in first.values():
        assert b"\r\n" not in content
    config["paths"]["raw"] = config["paths"]["raw"].parent / "another-raw"
    generate_data(config)
    assert snapshot(config) == first
    config["random_seed"] += 1
    generate_data(config, overwrite=True)
    changed = snapshot(config)
    assert all(changed[name] != first[name] for name in first)


@pytest.mark.parametrize("size", ["small", "medium", "large"])
def test_custom_counts_and_single_product_edge_case(config, size):
    config["dataset_sizes"][size] = 3
    config["generation"]["profiles"][size] = {"customers": 1, "products": 1}
    config["generation"].update(min_items_per_order=1, max_items_per_order=1,
                                min_price_cents=29, max_price_cents=29, max_quantity=3,
                                customer_start_date="2024-02-29", order_start_date="2024-02-29",
                                order_end_date="2024-02-29")
    assert generate_data(config, size) == {"customers": 1, "products": 1, "orders": 3, "order_items": 3}
    tables = read_tables(config)
    assert tables["customers"][0]["customer_id"] == "C000000000001"
    assert tables["products"][0]["unit_price"] == "0.29"
    assert all(row["order_date"] == "2024-02-29" for row in tables["orders"])
    assert all(Decimal(row["line_total"]) == Decimal("0.29") * int(row["quantity"])
               for row in tables["order_items"])


@pytest.mark.parametrize("field,value", [
    ("min_items_per_order", 0), ("max_items_per_order", 51),
    ("max_quantity", True), ("min_price_cents", 100001),
    ("max_price_cents", 1.5), ("categories", []),
    ("categories", ["Books", "Books"]), ("categories", [None]),
    ("order_start_date", "2025-01-01"), ("order_end_date", "2024-02-30"),
    ("customer_start_date", "2024-01-02"), ("order_end_date", "20241231"),
])
def test_invalid_generation_settings_do_not_write_files(config, field, value):
    config["generation"][field] = value
    with pytest.raises(ValueError):
        generate_data(config)
    assert not (config["paths"]["raw"] / "source").exists()


def test_unknown_size_and_invalid_counts(config):
    with pytest.raises(ValueError, match="Unknown dataset size"):
        generate_data(config, "unknown")
    for value in (0, -1, True, "10"):
        config["dataset_sizes"]["small"] = value
        with pytest.raises(ValueError):
            generate_data(config)
    config["dataset_sizes"]["small"] = 1
    config["generation"]["profiles"]["small"]["customers"] = 0
    with pytest.raises(ValueError):
        generate_data(config)


def test_overwrite_protection_and_staging_failure(config, monkeypatch):
    generate_data(config)
    before = snapshot(config)
    with pytest.raises(FileExistsError):
        generate_data(config)
    assert snapshot(config) == before
    def fail(*args):
        raise OSError("simulated generation failure")
    monkeypatch.setattr(data_generator, "_generate", fail)
    with pytest.raises(OSError, match="simulated generation failure"):
        generate_data(config, overwrite=True)
    assert snapshot(config) == before
    assert not list(config["paths"]["raw"].glob(".generate-*"))


def test_cli_success_and_existing_file_error(config, monkeypatch, capsys):
    monkeypatch.setattr(data_generator, "load_config", lambda path: config)
    assert data_generator.main(["--size", "small"]) == 0
    assert "Generated CSV files" in capsys.readouterr().out
    with pytest.raises(SystemExit) as exc:
        data_generator.main([])
    assert exc.value.code == 1
    assert "Generation failed" in capsys.readouterr().err
