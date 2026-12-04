"""Count observed defects independently from persisted generator summaries."""
import csv
from datetime import date
import json
import logging
import random

import pytest

from src import data_generator
from src.data_generator import DEFECT_TYPES, generate_data
from src.utils import PROJECT_ROOT, load_config


@pytest.fixture
def config(tmp_path):
    result = load_config(PROJECT_ROOT / "config/settings.yaml", project_root=tmp_path)
    result["dataset_sizes"]["small"] = 40
    result["generation"]["profiles"]["small"] = {"customers": 20, "products": 10}
    result["generation"]["defects"]["enabled"] = True
    result["generation"]["defects"]["rates"] = dict.fromkeys(DEFECT_TYPES, 0.0)
    yield result
    logger = logging.getLogger("src.data_generator")
    for handler in logger.handlers[:]:
        logger.removeHandler(handler)
        handler.close()


def outputs(config):
    root = config["paths"]["raw"] / "source"
    tables = {}
    for table in ("customers", "products", "orders", "order_items"):
        with (root / f"{table}.csv").open(encoding="utf-8", newline="") as stream:
            tables[table] = list(csv.DictReader(stream))
    return tables, json.loads((root / "generation_summary.json").read_text())


def observed(tables, categories):
    counts = {table: dict.fromkeys(DEFECT_TYPES, 0) for table in tables}
    missing = {"customers": "email", "products": "product_name", "orders": "status", "order_items": "unit_price"}
    for table, rows in tables.items():
        key = next(iter(rows[0]))
        counts[table]["duplicate_keys"] = len(rows) - len({row[key] for row in rows})
        counts[table]["missing_values"] = sum(row[missing[table]] == "" for row in rows)
        date_field = {"customers": "signup_date", "orders": "order_date"}.get(table)
        if date_field:
            for row in rows:
                try:
                    date.fromisoformat(row[date_field])
                except ValueError:
                    counts[table]["malformed_dates"] += 1
    counts["order_items"]["negative_quantities"] = sum(int(row["quantity"]) < 0 for row in tables["order_items"])
    counts["products"]["inconsistent_categories"] = sum(row["category"] not in categories for row in tables["products"])
    for table, field in (("orders", "customer_id"), ("order_items", "product_id")):
        counts[table]["invalid_foreign_keys"] = sum(row[field].startswith("INVALID_") for row in tables[table])
    return counts


@pytest.mark.parametrize("kind", DEFECT_TYPES)
@pytest.mark.parametrize("rate", [0.0, 0.4, 1.0])
def test_each_defect_independently_matches_actual_counts(config, kind, rate):
    config["generation"]["defects"]["rates"][kind] = rate
    rows = generate_data(config)
    tables, summary = outputs(config)
    actual = observed(tables, config["generation"]["categories"])
    assert summary["injected_counts"] == actual
    assert summary["totals_by_defect"] == {kind: sum(c[kind] for c in actual.values())
                                           for kind in DEFECT_TYPES}
    assert summary["row_counts"] == rows == {table: len(data) for table, data in tables.items()}
    for table, table_counts in actual.items():
        for defect, count in table_counts.items():
            assert count <= summary["eligible_counts"][table][defect]
            if defect != kind or rate == 0:
                assert count == 0
            elif rate == 1:
                assert count == summary["eligible_counts"][table][defect]
    if rate > 0:
        assert summary["totals_by_defect"][kind] > 0
    if kind == "invalid_foreign_keys":
        customers = {row["customer_id"] for row in tables["customers"]}
        products = {row["product_id"] for row in tables["products"]}
        assert sum(row["customer_id"] not in customers for row in tables["orders"]) == actual["orders"][kind]
        assert sum(row["product_id"] not in products for row in tables["order_items"]) == actual["order_items"][kind]


def test_combined_defects_reproducible_and_preserve_independent_streams(config):
    rates = config["generation"]["defects"]["rates"]
    rates.update(dict.fromkeys(DEFECT_TYPES, 0.4))
    state = random.getstate()
    generate_data(config)
    tables, summary = outputs(config)
    assert summary["injected_counts"] == observed(tables, config["generation"]["categories"])
    root = config["paths"]["raw"] / "source"
    before = {path.name: path.read_bytes() for path in root.iterdir()}
    generate_data(config, overwrite=True)
    assert {path.name: path.read_bytes() for path in root.iterdir()} == before
    assert random.getstate() == state
    rates["negative_quantities"] = 0.0
    generate_data(config, overwrite=True)
    without_negative, after = outputs(config)
    for table in tables:
        for first, second in zip(tables[table], without_negative[table]):
            assert {k: v for k, v in first.items() if k != "quantity"} == {
                k: v for k, v in second.items() if k != "quantity"}
    config["random_seed"] += 1
    generate_data(config, overwrite=True)
    assert outputs(config)[0] != without_negative


def test_explicit_clean_and_disabled_modes_and_absent_settings(config):
    config["generation"]["defects"]["rates"].update(dict.fromkeys(DEFECT_TYPES, 1.0))
    generate_data(config, mode="clean")
    tables, summary = outputs(config)
    assert summary["mode"] == "clean"
    assert not any(summary["totals_by_defect"].values())
    config["generation"]["defects"]["enabled"] = False
    generate_data(config, overwrite=True)
    assert outputs(config)[0] == tables
    del config["generation"]["defects"]
    generate_data(config, overwrite=True)
    assert outputs(config)[0] == tables


@pytest.mark.parametrize("rate", [-0.1, 1.1, True, "0.1", None, float("nan"), float("inf")])
def test_invalid_rates_fail_before_output(config, rate):
    config["generation"]["defects"]["rates"]["missing_values"] = rate
    with pytest.raises(ValueError):
        generate_data(config)
    assert not config["paths"]["raw"].exists()


@pytest.mark.parametrize("options", [None, [], {"enabled": "true"}, {"rates": []}, {"rates": {"typo": 0.1}}])
def test_invalid_defect_options(config, options):
    config["generation"]["defects"] = options
    with pytest.raises(ValueError):
        generate_data(config)
    assert not config["paths"]["raw"].exists()


def test_one_row_duplicate_eligibility(config):
    config["dataset_sizes"]["small"] = 1
    config["generation"].update(min_items_per_order=1, max_items_per_order=1)
    config["generation"]["profiles"]["small"] = {"customers": 1, "products": 1}
    config["generation"]["defects"]["rates"]["duplicate_keys"] = 1.0
    generate_data(config)
    _, summary = outputs(config)
    assert summary["totals_by_defect"]["duplicate_keys"] == 0
    assert all(counts["duplicate_keys"] == 0 for counts in summary["eligible_counts"].values())


def test_summary_only_overwrite_protection(config):
    root = config["paths"]["raw"] / "source"
    root.mkdir(parents=True)
    report = root / "generation_summary.json"
    report.write_text("old summary")
    with pytest.raises(FileExistsError):
        generate_data(config)
    assert report.read_text() == "old summary"


def test_failure_during_injection_preserves_all_outputs(config, monkeypatch):
    generate_data(config)
    root = config["paths"]["raw"] / "source"
    before = {p.name: p.read_bytes() for p in root.iterdir()}
    def fail(*args):
        raise OSError("injection failure")
    monkeypatch.setattr(data_generator, "_inject_defects", fail)
    with pytest.raises(OSError, match="injection failure"):
        generate_data(config, overwrite=True)
    assert {p.name: p.read_bytes() for p in root.iterdir()} == before
    assert not list(root.parent.glob(".generate-*"))


def test_cli_override_and_summary_logging(config, monkeypatch):
    config["generation"]["defects"]["enabled"] = False
    config["generation"]["defects"]["rates"]["missing_values"] = 1.0
    monkeypatch.setattr(data_generator, "load_config", lambda path: config)
    assert data_generator.main(["--mode", "defective"]) == 0
    _, summary = outputs(config)
    assert summary["mode"] == "defective"
    assert summary["totals_by_defect"]["missing_values"] > 0
    log = (config["paths"]["logs"] / config["logging"]["file"]).read_text()
    assert "injected_defects=" in log and "rows=" in log
    assert "@example.com" not in log and "C000000000001" not in log


def test_noncanonical_category_does_not_match_another_configured_value(config):
    config["generation"]["categories"] = ["Books", "  bOOKS  "]
    config["generation"]["defects"]["rates"]["inconsistent_categories"] = 1.0
    generate_data(config)
    tables, summary = outputs(config)
    assert all(row["category"] not in config["generation"]["categories"] for row in tables["products"])
    assert summary["totals_by_defect"]["inconsistent_categories"] == 10


def test_invalid_mode_fails_before_output(config):
    with pytest.raises(ValueError, match="mode must"):
        generate_data(config, mode="unknown")
    assert not config["paths"]["raw"].exists()
