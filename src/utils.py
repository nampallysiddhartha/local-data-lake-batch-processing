"""Shared configuration, filesystem, logging, and local Spark utilities."""
from __future__ import annotations

import logging
import os
from pathlib import Path
import re
import sys
from threading import RLock
from typing import Any, Mapping

import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[1]
_LOG_LOCK = RLock()
_LOG_FORMAT = "%(asctime)s | %(levelname)s | %(name)s | %(module)s | %(message)s"


def _mapping(value: Any, name: str) -> dict:
    if not isinstance(value, dict) or not value:
        raise ValueError(f"{name} must be a non-empty mapping")
    return value


def _text(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be a non-empty string")
    return value


def load_config(config_path: str | Path | None = None, *,
                project_root: str | Path | None = None) -> dict[str, Any]:
    """Read safe YAML, validate settings, and return absolute directory paths.

    Relative config paths and configured directories use project_root. Loading
    configuration does not create directories or change the global random state.
    """
    root = Path(project_root).expanduser().resolve() if project_root else PROJECT_ROOT
    path = Path(config_path).expanduser() if config_path else Path("config/settings.yaml")
    if not path.is_absolute():
        path = root / path
    try:
        with path.open(encoding="utf-8") as stream:
            settings = yaml.safe_load(stream)
    except yaml.YAMLError as exc:
        raise ValueError(f"Invalid YAML configuration: {path}") from exc
    settings = _mapping(settings, "configuration")
    paths = _mapping(settings.get("paths"), "paths")
    for name in ("raw", "cleaned", "processed", "logs", "spark_warehouse"):
        value = Path(_text(paths.get(name), f"paths.{name}")).expanduser()
        paths[name] = (root / value).resolve()
    seed = settings.get("random_seed")
    if type(seed) is not int or not 0 <= seed <= 2**32 - 1:
        raise ValueError("random_seed must be an integer between 0 and 2**32 - 1")
    sizes = _mapping(settings.get("dataset_sizes"), "dataset_sizes")
    for name in ("small", "medium", "large"):
        if type(sizes.get(name)) is not int or sizes[name] <= 0:
            raise ValueError(f"dataset_sizes.{name} must be a positive integer")
    spark = _mapping(settings.get("spark"), "spark")
    _text(spark.get("app_name"), "spark.app_name")
    if not re.fullmatch(r"local(?:\[(?:\*|[1-9]\d*)(?:,[1-9]\d*)?\])?", str(spark.get("master", ""))):
        raise ValueError("spark.master must specify a local Spark master")
    if spark.get("log_level") not in {"ALL", "DEBUG", "INFO", "WARN", "ERROR", "FATAL", "OFF", "TRACE"}:
        raise ValueError("Invalid spark.log_level")
    options = _mapping(spark.get("config"), "spark.config")
    for key, value in options.items():
        if not isinstance(key, str) or not key.startswith("spark."):
            raise ValueError("Spark configuration keys must start with 'spark.'")
        if not isinstance(value, (str, int, float, bool)):
            raise ValueError(f"Invalid Spark configuration value: {key}")
    log = _mapping(settings.get("logging"), "logging")
    if log.get("level") not in {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}:
        raise ValueError("Invalid logging.level")
    filename = _text(log.get("file"), "logging.file")
    if filename in {".", ".."} or "/" in filename or "\\" in filename or ":" in filename:
        raise ValueError("logging.file must be a filename, not a path")
    return settings


def create_directories(config: Mapping[str, Any]) -> None:
    """Create configured directories idempotently; surface permission errors."""
    for directory in config["paths"].values():
        Path(directory).mkdir(parents=True, exist_ok=True)


def setup_logger(name: str, config: Mapping[str, Any]) -> logging.Logger:
    """Configure one console and one UTF-8 file handler per named logger.

    Repeated calls reuse handlers. Changed destinations replace and close the
    handlers owned by this utility. Root and third-party handlers are untouched.
    """
    _text(name, "logger name")
    destination = Path(config["paths"]["logs"]) / config["logging"]["file"]
    destination = destination.resolve()
    destination.parent.mkdir(parents=True, exist_ok=True)
    level = config["logging"]["level"]
    with _LOG_LOCK:
        logger = logging.getLogger(name)
        owned = [h for h in logger.handlers if getattr(h, "_data_lake_handler", False)]
        signature = (str(destination), level)
        if len(owned) != 2 or any(getattr(h, "_data_lake_signature", None) != signature for h in owned):
            # Open the new file first so failures leave existing handlers usable.
            file_handler = logging.FileHandler(destination, encoding="utf-8")
            console_handler = logging.StreamHandler()
            for handler in owned:
                logger.removeHandler(handler)
                handler.close()
            for handler in (console_handler, file_handler):
                handler.setFormatter(logging.Formatter(_LOG_FORMAT))
                handler.setLevel(level)
                handler._data_lake_handler = True
                handler._data_lake_signature = signature
                logger.addHandler(handler)
        logger.setLevel(level)
        logger.propagate = False
        return logger


def initialize_spark(config: Mapping[str, Any]):
    """Start (or reuse) a local SparkSession; caller must stop it when finished.

    Spark's JVM logging is controlled separately from Python application logging.
    Driver memory settings take effect only when a new JVM starts.
    """
    from pyspark.sql import SparkSession

    create_directories(config)
    logger = setup_logger(__name__, config)
    # Use the current interpreter for local Python workers, including on Windows.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    spark_config = config["spark"]
    builder = SparkSession.builder.appName(spark_config["app_name"]).master(spark_config["master"])
    for key, value in spark_config["config"].items():
        builder = builder.config(key, str(value).lower() if isinstance(value, bool) else str(value))
    builder = builder.config("spark.sql.warehouse.dir", Path(config["paths"]["spark_warehouse"]).as_uri())
    try:
        session = builder.getOrCreate()
        session.sparkContext.setLogLevel(spark_config["log_level"])
    except Exception:
        logger.exception("Spark initialization failed; check Python, Java 17, and JAVA_HOME")
        raise
    logger.info("Spark %s initialized with master %s", session.version, session.sparkContext.master)
    return session
