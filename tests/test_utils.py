"""Behavioral checks for environment utilities and a real local Spark job."""
import logging
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import uuid

import pytest
import yaml

from src.utils import PROJECT_ROOT, create_directories, initialize_spark, load_config, setup_logger


@pytest.fixture
def config(tmp_path):
    return load_config(PROJECT_ROOT / "config/settings.yaml", project_root=tmp_path)


def write_config(tmp_path, settings):
    path = tmp_path / "settings.yaml"
    path.write_text(yaml.safe_dump(settings), encoding="utf-8")
    return path


def test_config_is_independent_of_working_directory(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    settings = load_config()
    assert settings["paths"]["raw"] == PROJECT_ROOT / "data/raw"
    assert settings["random_seed"] == 42
    assert settings["dataset_sizes"]["small"] == 1000
    assert not settings["spark"]["config"]["spark.ui.enabled"]


def test_directory_creation_is_idempotent(config):
    create_directories(config)
    marker = config["paths"]["raw"] / "keep.txt"
    marker.write_text("keep", encoding="utf-8")
    create_directories(config)
    assert all(Path(p).is_dir() for p in config["paths"].values())
    assert marker.read_text(encoding="utf-8") == "keep"


@pytest.mark.parametrize("section,key,value", [
    (None, "random_seed", True),
    ("dataset_sizes", "small", 0),
    ("paths", "raw", ""),
    ("spark", "master", "spark://remote:7077"),
    ("spark", "log_level", "invalid"),
    ("logging", "level", "invalid"),
    ("logging", "file", "../outside.log"),
])
def test_invalid_settings_are_rejected(tmp_path, section, key, value):
    settings = yaml.safe_load((PROJECT_ROOT / "config/settings.yaml").read_text())
    target = settings if section is None else settings[section]
    target[key] = value
    with pytest.raises(ValueError):
        load_config(write_config(tmp_path, settings))


@pytest.mark.parametrize("content", ["", "- item", "paths: [unclosed"])
def test_bad_yaml_is_rejected(tmp_path, content):
    path = tmp_path / "bad.yaml"
    path.write_text(content)
    with pytest.raises(ValueError):
        load_config(path)


def test_missing_configuration(tmp_path):
    with pytest.raises(FileNotFoundError):
        load_config(tmp_path / "missing.yaml")


def close_logger(logger):
    for handler in logger.handlers[:]:
        logger.removeHandler(handler)
        handler.close()


def test_logger_outputs_once_and_filters_levels(config, capsys):
    name = f"test.logger.{uuid.uuid4().hex}"
    logger = setup_logger(name, config)
    try:
        with ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(lambda _: setup_logger(name, config), range(12)))
        assert len(logger.handlers) == 2
        assert not logger.propagate
        logger.debug("hidden message")
        logger.info("visible message")
        for handler in logger.handlers:
            handler.flush()
        console = capsys.readouterr().err
        file_text = (config["paths"]["logs"] / "application.log").read_text()
        for text in (console, file_text):
            assert text.count("visible message") == 1
            assert "hidden message" not in text
            assert f"| INFO | {name} | test_utils |" in text
            assert text[:4].isdigit()  # timestamp year
    finally:
        close_logger(logger)


def test_logger_reconfiguration_closes_old_file(config):
    logger = setup_logger(f"test.logger.{uuid.uuid4().hex}", config)
    old_file = next(h for h in logger.handlers if isinstance(h, logging.FileHandler))
    try:
        config["logging"]["file"] = "changed.log"
        config["logging"]["level"] = "DEBUG"
        assert setup_logger(logger.name, config) is logger
        logger.debug("new destination")
        assert len(logger.handlers) == 2
        assert old_file.stream is None
        assert "new destination" in (config["paths"]["logs"] / "changed.log").read_text()
    finally:
        close_logger(logger)


@pytest.mark.spark
def test_spark_startup_and_local_job(config):
    session = initialize_spark(config)
    try:
        assert session.sparkContext.master == "local[2]"
        assert session.conf.get("spark.sql.shuffle.partitions") == "4"
        assert session.conf.get("spark.sql.session.timeZone") == "UTC"
        assert session.range(10).count() == 10
        # Exercise Python worker startup as well as the JVM engine.
        assert session.sparkContext.parallelize([1, 2, 3], 2).map(lambda n: n * 2).collect() == [2, 4, 6]
    finally:
        session.stop()
        close_logger(logging.getLogger("src.utils"))
