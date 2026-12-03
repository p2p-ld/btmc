import pytest

from btmc import Config
from btmc.protocol.shared import Shared

__all__ = ["OUR_ID", "shared"]

OUR_ID = b"A" * 20


@pytest.fixture
def shared(config: Config) -> Shared:
    """What the torrents of a client share, with our peer id"""
    return Shared(config, OUR_ID)
