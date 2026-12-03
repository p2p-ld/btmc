import logging
from collections.abc import Iterator
from pathlib import Path

import platformdirs
import pytest

from btmc import Config
from btmc.config import PathConfig

__all__ = ["config", "log_dir", "state_dir"]


@pytest.fixture(autouse=True)
def state_dir(tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch) -> Path:
    """
    The default :attr:`.PathConfig.state_dir`, a new one for each test, so tests never touch
    the real one, or see each other's resume files. Also for configs made inside btmc,
    like the CLI's.
    """
    path = tmp_path_factory.mktemp("state")
    monkeypatch.setattr(platformdirs, "user_state_path", lambda *args, **kwargs: path)
    return path


@pytest.fixture(autouse=True)
def log_dir(
    tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch
) -> Iterator[Path]:
    """
    The default :attr:`.PathConfig.log_dir`, a new one for each test, so tests never log
    to the real one. The ``btmc`` logger's handlers are closed after each test,
    so one test's logging settings don't carry over to the next.
    """
    path = tmp_path_factory.mktemp("logs")
    monkeypatch.setattr(platformdirs, "user_log_path", lambda *args, **kwargs: path)
    yield path
    root = logging.getLogger("btmc")
    for handler in list(root.handlers):
        root.removeHandler(handler)
        handler.close()


@pytest.fixture
def config(request: pytest.FixtureRequest, tmp_path: Path, state_dir: Path) -> Config:
    """
    Downloads go in ``tmp_path``. Parametrize indirectly with a dict of the other groups
    of settings, like ``{"peers": PeerConfig(pipeline_depth=1)}``.
    """
    paths = PathConfig(download_dir=tmp_path, state_dir=state_dir)
    return Config(paths=paths, **getattr(request, "param", {}))
