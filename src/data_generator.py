"""Reproducible, clean business CSV datasets; no Spark or ingestion required.

Run from the repository root: python -m src.data_generator --size small
Money is calculated as integer cents and serialized as exact two-place strings.
"""
from __future__ import annotations

import argparse
import csv
from datetime import date, timedelta
from pathlib import Path
import random
from tempfile import TemporaryDirectory
from typing import Any, Mapping

from src.utils import load_config, setup_logger

HEADERS = {
    "customers": ("customer_id", "customer_name", "email", "city", "country", "signup_date"),
    "products": ("product_id", "product_name", "category", "unit_price"),
    "orders": ("order_id", "customer_id", "order_date", "status", "currency", "total_amount"),
    "order_items": ("order_item_id", "order_id", "product_id", "quantity", "unit_price", "line_total"),
}
_LOCATIONS = (("New York", "US"), ("Austin", "US"), ("Seattle", "US"),
              ("Boston", "US"), ("Chicago", "US"))
_STATUSES = ("processing", "shipped", "delivered")


def _positive_int(value: Any, name: str) -> int:
    if type(value) is not int or value <= 0:
        raise ValueError(f"{name} must be a positive integer")
    return value


def _date(value: Any, name: str) -> date:
    if not isinstance(value, str):
        raise ValueError(f"{name} must be an ISO date string (YYYY-MM-DD)")
    try:
        parsed = date.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(f"{name} must be an ISO date string (YYYY-MM-DD)") from exc
    if parsed.isoformat() != value:
        raise ValueError(f"{name} must use YYYY-MM-DD")
    return parsed


def _settings(config: Mapping[str, Any], size: str) -> dict[str, Any]:
    """Validate all generation inputs before touching output files."""
    sizes = config.get("dataset_sizes")
    if not isinstance(sizes, Mapping) or size not in sizes:
        raise ValueError(f"Unknown dataset size: {size!r}")
    settings = config.get("generation")
    if not isinstance(settings, Mapping):
        raise ValueError("generation must be a mapping")
    settings = dict(settings)
    profiles = settings.get("profiles")
    if not isinstance(profiles, Mapping) or not isinstance(profiles.get(size), Mapping):
        raise ValueError(f"generation.profiles.{size} must be a mapping")
    profile = profiles[size]
    settings["customers"] = _positive_int(profile.get("customers"), "customers")
    settings["products"] = _positive_int(profile.get("products"), "products")
    settings["orders"] = _positive_int(sizes[size], f"dataset_sizes.{size}")
    for field in ("min_items_per_order", "max_items_per_order", "max_quantity",
                  "min_price_cents", "max_price_cents"):
        settings[field] = _positive_int(settings.get(field), field)
    if not settings["min_items_per_order"] <= settings["max_items_per_order"] <= settings["products"]:
        raise ValueError("Item limits must satisfy 1 <= min <= max <= product count")
    if settings["min_price_cents"] > settings["max_price_cents"]:
        raise ValueError("min_price_cents must not exceed max_price_cents")
    for field in ("customer_start_date", "order_start_date", "order_end_date"):
        settings[field] = _date(settings.get(field), field)
    if not settings["customer_start_date"] <= settings["order_start_date"] <= settings["order_end_date"]:
        raise ValueError("Dates must satisfy customer_start <= order_start <= order_end")
    categories = settings.get("categories")
    if (not isinstance(categories, list) or not categories
            or any(not isinstance(c, str) or not c.strip() for c in categories)):
        raise ValueError("categories must be a non-empty list of non-empty strings")
    if len(set(categories)) != len(categories):
        raise ValueError("categories must be unique")
    seed = config.get("random_seed")
    if type(seed) is not int or not 0 <= seed <= 2**32 - 1:
        raise ValueError("random_seed must be an integer between 0 and 2**32 - 1")
    settings["seed"] = seed
    return settings


def _key(prefix: str, number: int) -> str:
    # Width does not depend on the selected size, so keys keep their format.
    return f"{prefix}{number:012d}"


def _money(cents: int) -> str:
    return f"{cents // 100}.{cents % 100:02d}"


def _random_date(rng: random.Random, start: date, end: date) -> str:
    return (start + timedelta(days=rng.randrange((end - start).days + 1))).isoformat()


def _write_csv(path: Path, header: tuple[str, ...], rows) -> None:
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream, lineterminator="\n")
        writer.writerow(header)
        writer.writerows(rows)


def _generate(directory: Path, settings: Mapping[str, Any]) -> dict[str, int]:
    # Separate RNG streams avoid coupling customer attributes to order sampling.
    customers_rng = random.Random(f"{settings['seed']}:customers")
    products_rng = random.Random(f"{settings['seed']}:products")
    orders_rng = random.Random(f"{settings['seed']}:orders")

    def customers():
        for number in range(1, settings["customers"] + 1):
            city, country = customers_rng.choice(_LOCATIONS)
            yield (_key("C", number), f"Customer {number:012d}",
                   f"customer{number:012d}@example.com", city, country,
                   _random_date(customers_rng, settings["customer_start_date"], settings["order_start_date"]))

    # Only the catalog prices are retained; orders and items are streamed.
    prices = [products_rng.randint(settings["min_price_cents"], settings["max_price_cents"])
              for _ in range(settings["products"])]

    def products():
        for number, price in enumerate(prices, 1):
            yield (_key("P", number), f"Product {number:012d}",
                   products_rng.choice(settings["categories"]), _money(price))

    _write_csv(directory / "customers.csv", HEADERS["customers"], customers())
    _write_csv(directory / "products.csv", HEADERS["products"], products())
    item_number = 0
    with (directory / "orders.csv").open("w", encoding="utf-8", newline="") as orders_file, \
            (directory / "order_items.csv").open("w", encoding="utf-8", newline="") as items_file:
        orders_writer = csv.writer(orders_file, lineterminator="\n")
        items_writer = csv.writer(items_file, lineterminator="\n")
        orders_writer.writerow(HEADERS["orders"])
        items_writer.writerow(HEADERS["order_items"])
        for number in range(1, settings["orders"] + 1):
            order_id = _key("O", number)
            customer_id = _key("C", orders_rng.randint(1, settings["customers"]))
            order_date = _random_date(orders_rng, settings["order_start_date"], settings["order_end_date"])
            status = orders_rng.choice(_STATUSES)
            item_count = orders_rng.randint(settings["min_items_per_order"], settings["max_items_per_order"])
            selected_products = orders_rng.sample(range(1, settings["products"] + 1), item_count)
            total_cents = 0
            for product in selected_products:
                quantity = orders_rng.randint(1, settings["max_quantity"])
                price = prices[product - 1]
                line_cents = quantity * price
                total_cents += line_cents
                item_number += 1
                items_writer.writerow((_key("I", item_number), order_id, _key("P", product),
                                       quantity, _money(price), _money(line_cents)))
            orders_writer.writerow((order_id, customer_id, order_date, status, "USD", _money(total_cents)))
    return {"customers": settings["customers"], "products": settings["products"],
            "orders": settings["orders"], "order_items": item_number}


def generate_data(config: Mapping[str, Any], size: str = "small", *,
                  overwrite: bool = False) -> dict[str, int]:
    """Write four clean CSVs under paths.raw/source and return their row counts.

    Existing target files require explicit overwrite. Generation is staged in a
    temporary sibling directory before each CSV is replaced. A filesystem error
    during replacement can leave a partial publication; concurrent writers are
    unsupported. No ingestion or defect injection occurs here.
    """
    settings = _settings(config, size)
    source = Path(config["paths"]["raw"]) / "source"
    targets = [source / f"{table}.csv" for table in HEADERS]
    if not overwrite and any(path.exists() for path in targets):
        raise FileExistsError(f"Generated CSV files already exist in {source}; use overwrite=True or --overwrite")
    source.parent.mkdir(parents=True, exist_ok=True)
    logger = setup_logger(__name__, config)
    with TemporaryDirectory(prefix=".generate-", dir=source.parent) as temporary:
        staging = Path(temporary)
        counts = _generate(staging, settings)
        source.mkdir(parents=True, exist_ok=True)
        for target in targets:
            (staging / target.name).replace(target)
    logger.info("Generated %s dataset in %s: %s", size, source, counts)
    return counts


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, help="YAML config path (relative paths use the project root)")
    parser.add_argument("--size", choices=("small", "medium", "large"), default="small")
    parser.add_argument("--overwrite", action="store_true", help="Replace existing generated CSV files")
    args = parser.parse_args(argv)
    try:
        config = load_config(args.config)
        counts = generate_data(config, args.size, overwrite=args.overwrite)
    except (OSError, ValueError) as exc:
        parser.exit(1, f"Generation failed: {exc}\n")
    print(f"Generated CSV files in {config['paths']['raw'] / 'source'}: {counts}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
