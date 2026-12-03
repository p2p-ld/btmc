"""Loggers for btmc's parts, all under one logger that's set up from a :class:`.Config`"""

from __future__ import annotations

import logging
from collections.abc import MutableMapping
from logging.handlers import RotatingFileHandler
from typing import TYPE_CHECKING, Any, Protocol

from btmc.config import Config

if TYPE_CHECKING:
    from rich.console import Console

LOG_FILE = "btmc.log"
"""The log file's name, in :attr:`.PathConfig.log_dir`"""


class BtmcLogger(logging.LoggerAdapter[logging.Logger]):
    """
    The logger of one of btmc's objects, from :func:`.init_logger`, which starts every message
    with which one it is, like ``[10.0.0.1:6881] closed: idle``, if it's given an identifier.

    A lot of the names of objects can't be used as logger names,
    and we also don't want to create a zillion logger objects for every peer.
    But also, if we don't have the peer address then the log message is useless,
    and we don't want to have to worry about remember including it every time.

    Also, we want to be able to nest our loggers underneath a different handler,
    so we don't want to set the identifier on the handler.

    So, the adapter is the best fit for that,
    (that's exactly what they're for)

    Args:
        logger: the logger for that part of btmc
        identifier: which object it is, like a torrent's name or a peer's address
    """

    def __init__(self, logger: logging.Logger, identifier: str | None = None):
        super().__init__(logger)
        self.identifier = identifier

    def process(
        self, msg: Any, kwargs: MutableMapping[str, Any]
    ) -> tuple[Any, MutableMapping[str, Any]]:
        if self.identifier is None:
            return msg, kwargs
        return f"[{self.identifier}] {msg}", kwargs


class Logged(Protocol):
    """Something with a logger of its own, from :func:`.init_logger`"""

    _log: BtmcLogger


def init_logger(
    name: str, config: Config, identifier: str | None = None, console: Console | None = None
) -> BtmcLogger:
    """
    The logger for a part of btmc, like ``"protocol.swarm"``.

    Without a :attr:`.LogConfig.root`, it logs to ``btmc.protocol.swarm``. The first call
    sets up the ``btmc`` logger with the config's logging settings: to stderr, and to a
    rotating file in :attr:`.PathConfig.log_dir`, each at its own level. Later calls leave it be.

    With a log root, like ``"sciop"``, it logs to ``sciop.btmc.protocol.swarm``,
    and nothing is set up, so its logs go wherever that application's do.

    Args:
        name: the part of btmc, named like its module
        config: the logging settings
        identifier: which object is logging, like a torrent's name or a peer's address,
            put in front of each message. Not part of the logger's name, since loggers
            are kept forever, and names like addresses would make one for every peer.
        console: the rich console to log to stderr through, like one showing progress bars,
            so logs are printed above them
    """
    if config.logging.root is not None:
        return BtmcLogger(logging.getLogger(f"{config.logging.root}.btmc.{name}"), identifier)
    root = logging.getLogger("btmc")
    if not root.handlers:
        _add_handlers(root, config, console)
    return BtmcLogger(logging.getLogger(f"btmc.{name}"), identifier)


def _add_handlers(root: logging.Logger, config: Config, console: Console | None) -> None:
    stderr: logging.Handler
    try:
        from rich.console import Console
        from rich.logging import RichHandler
    except ImportError:
        # rich comes with the cli extra
        stderr = logging.StreamHandler()
        stderr.setFormatter(logging.Formatter("%(levelname)s [%(name)s]: %(message)s"))
    else:
        stderr = RichHandler(console=console or Console(stderr=True), show_path=False)
        stderr.setFormatter(logging.Formatter("[%(name)s] %(message)s"))
    stderr.setLevel(config.logging.level_stderr)
    root.addHandler(stderr)

    log_dir = config.paths.log_dir
    if log_dir is not None:
        log_dir.mkdir(parents=True, exist_ok=True)
        # opened when the first line is written
        file = RotatingFileHandler(log_dir / LOG_FILE, maxBytes=2**22, backupCount=5, delay=True)
        file.setFormatter(logging.Formatter("[%(asctime)s] %(levelname)s [%(name)s]: %(message)s"))
        file.setLevel(config.logging.level_file)
        root.addHandler(file)
    root.setLevel(min(handler.level for handler in root.handlers))
