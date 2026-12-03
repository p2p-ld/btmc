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
    path = tmp_path_factory.mktemp("state")
    monkeypatch.setattr(platformdirs, "user_state_path", lambda *args, **kwargs: path)
    return path


@pytest.fixture(autouse=True)
def log_dir(
    tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch
) -> Iterator[Path]:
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
    Parametrize indirectly with a dict of overrides, like ``{"peers": PeerConfig(pipeline_depth=1)}``.
    """
    paths = PathConfig(download_dir=tmp_path, state_dir=state_dir)
    return Config(paths=paths, **getattr(request, "param", {}))
