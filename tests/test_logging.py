import io
import logging
from pathlib import Path

import pytest
from rich.console import Console

from btmc import Config
from btmc.config import LogConfig, LogLevel
from btmc.logging import LOG_FILE, init_logger


def test_init_logger(log_dir: Path):
    """
    The first logger sets up the btmc logger to log to stderr and a file in the log directory,
    each at its own level, and later ones leave it be
    """
    config = Config(logging=LogConfig(level_stderr=LogLevel.ERROR, level_file=LogLevel.DEBUG))
    log = init_logger("protocol.thing", config)
    assert log.name == "btmc.protocol.thing"
    root = logging.getLogger("btmc")
    stderr, file = root.handlers
    assert stderr.level == logging.ERROR
    assert file.level == logging.DEBUG
    log.debug("a detail")
    file.flush()
    assert "DEBUG [btmc.protocol.thing]: a detail" in (log_dir / LOG_FILE).read_text()
    init_logger("other", Config(logging=LogConfig(level_stderr=LogLevel.DEBUG)))
    assert root.handlers == [stderr, file]
    assert stderr.level == logging.ERROR


def test_console():
    """Logs go through a console that's given, like one showing progress bars"""
    console = Console(file=io.StringIO())
    init_logger("thing", Config(), console=console).warning("careful")
    assert "careful" in console.file.getvalue()  # type: ignore[attr-defined]


def test_identifier(caplog: pytest.LogCaptureFixture):
    """An object's identifier starts each of its messages, but isn't part of the logger's name"""
    config = Config(logging=LogConfig(root="sciop"))
    log = init_logger("protocol.thing", config, "10.0.0.1:6881")
    log.warning("%d peers", 3)
    init_logger("protocol.thing", config).warning("anonymous")
    assert [r.getMessage() for r in caplog.records] == ["[10.0.0.1:6881] 3 peers", "anonymous"]
    assert {r.name for r in caplog.records} == {"sciop.btmc.protocol.thing"}


def test_log_root(caplog: pytest.LogCaptureFixture):
    """Under another application's logger, btmc's logs are left to it"""
    log = init_logger("protocol.thing", Config(logging=LogConfig(root="sciop")))
    assert log.name == "sciop.btmc.protocol.thing"
    assert logging.getLogger("btmc").handlers == []
    assert logging.getLogger("sciop").handlers == []
    log.warning("hello")
    assert [r.name for r in caplog.records] == ["sciop.btmc.protocol.thing"]
