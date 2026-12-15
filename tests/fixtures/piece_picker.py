import pytest
from torrent_models import Torrent

from btmc.protocol.piece_picker import PiecePicker
from btmc.protocol.shared import Shared

__all__ = ["picker"]


@pytest.fixture
def picker(torrent_model: Torrent, shared: Shared) -> PiecePicker:
    """The torrent's pieces, with none wanted or had yet"""
    return PiecePicker(torrent_model.layout, shared.config, shared.buffered)
