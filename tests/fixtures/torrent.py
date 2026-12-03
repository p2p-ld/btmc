from collections.abc import AsyncIterator
from pathlib import Path

import anyio
import pytest
from torrent_models import Torrent, TorrentCreate, TorrentVersion
from torrent_models.create import list_files

from btmc import TorrentHandle
from btmc.protocol.shared import Shared
from btmc.protocol.torrent import TorrentState
from btmc.utils import torrent_name

from .data import PIECE_LENGTH
from .tracker import TrackerUrls

__all__ = [
    "new_torrent",
    "torrent",
    "torrent_dir",
    "torrent_file",
    "torrent_files",
    "torrent_model",
    "torrent_models",
    "version",
]


@pytest.fixture(scope="session")
def torrent_dir(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return tmp_path_factory.mktemp("torrents")


@pytest.fixture(scope="session")
def torrent_files(
    test_data: Path, tracker_urls: TrackerUrls, torrent_dir: Path
) -> dict[TorrentVersion, Path]:
    """
    A .torrent file of the :func:`.test_data` for each version, made by torrent-models
    the way libtorrent would make it, announcing to the :func:`.tracker`, all in one directory.
    Clients that use their trackers need the :func:`.tracker` to be running.
    """
    src = test_data / "testdata"
    create = TorrentCreate(
        paths=list_files(src),
        path_root=src,
        piece_length=PIECE_LENGTH,
        trackers=[tracker_urls.http, tracker_urls.udp],
    )
    files = {}
    for version in TorrentVersion:
        files[version] = torrent_dir / f"{version}.torrent"
        create.generate(version).write(files[version])
    return files


@pytest.fixture(scope="session")
def torrent_models(torrent_files: dict[TorrentVersion, Path]) -> dict[TorrentVersion, Torrent]:
    """The :func:`.torrent_files`, read with torrent-models"""
    return {version: Torrent.read(path) for version, path in torrent_files.items()}


@pytest.fixture(params=list(TorrentVersion))
def version(request: pytest.FixtureRequest) -> TorrentVersion:
    """
    Each torrent version in turn, for :func:`.torrent_file` and :func:`.torrent_model`.
    Parametrize indirectly to use only some.
    """
    return TorrentVersion(request.param)


@pytest.fixture
def torrent_file(version: TorrentVersion, torrent_files: dict[TorrentVersion, Path]) -> Path:
    """The .torrent file of the test data for :func:`.version`"""
    return torrent_files[version]


@pytest.fixture
def torrent_model(
    version: TorrentVersion, torrent_models: dict[TorrentVersion, Torrent]
) -> Torrent:
    """The :func:`.torrent_file`, read with torrent-models"""
    return torrent_models[version]


@pytest.fixture
async def new_torrent(
    request: pytest.FixtureRequest, torrent_model: Torrent, shared: Shared, tmp_path: Path
) -> TorrentHandle:
    """
    The torrent, with no trackers, fetched into ``tmp_path``, that isn't running yet.
    Parametrize indirectly with a dict of other arguments,
    like ``{"trackers": None}`` for the torrent's own trackers.
    """
    options = {"trackers": [], **getattr(request, "param", {})}
    root = tmp_path / torrent_name(torrent_model)
    return TorrentHandle(torrent_model, root, shared, **options)


@pytest.fixture
async def torrent(new_torrent: TorrentHandle) -> AsyncIterator[TorrentHandle]:
    """The :func:`.new_torrent`, running, once it's checked the disk"""
    async with anyio.create_task_group() as tg:
        tg.start_soon(new_torrent.run)
        await new_torrent.wait_state(TorrentState.RUNNING)
        yield new_torrent
        await new_torrent.stop()
