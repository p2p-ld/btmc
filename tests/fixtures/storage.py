from pathlib import Path

import pytest
from torrent_models import Torrent

from btmc.protocol.shared import Shared
from btmc.storage import PieceStore

__all__ = ["store"]


@pytest.fixture
def store(torrent_model: Torrent, shared: Shared, tmp_path: Path) -> PieceStore:
    """Where the torrent's pieces go, in ``tmp_path``, with the client's limit on open files"""
    resume = tmp_path / "state" / "t.have"
    return PieceStore(tmp_path / "data", torrent_model.layout.n_pieces, resume, shared.files)
