from collections.abc import AsyncIterator

import pytest
from torrent_models import Torrent

from btmc import Client, Config, Event, TorrentHandle
from btmc.protocol.torrent import TorrentState

from .seeders import LtSeeder
from .tracker import MiniTracker

__all__ = ["client", "new_client", "one_torrent", "seeded"]


@pytest.fixture
async def new_client(config: Config) -> AsyncIterator[Client]:
    """A client that hasn't started yet, stopped after the test if it started"""
    client = Client(config=config)
    yield client
    await client.stop()


@pytest.fixture
async def client(new_client: Client, tracker: MiniTracker) -> AsyncIterator[Client]:
    """
    The :func:`.new_client`, running. After the test it stops, and every torrent it had
    has closed its connections and left the tracker's swarms.
    """
    added: list[TorrentHandle] = []
    async with new_client as client:
        client.add_callback(Event.ADDED, added.append)
        yield client
    for t in added:
        assert not t.swarm.peers
    assert not tracker.swarms_of(client.peer_id)


@pytest.fixture
async def one_torrent(client: Client, torrent_model: Torrent) -> TorrentHandle:
    """
    The torrent, added to the client with no trackers, so it has no peers unless given some,
    once it's running
    """
    t = client.add(torrent_model, trackers=[])
    await t.wait_state(TorrentState.RUNNING)
    return t


@pytest.fixture
async def seeded(client: Client, torrent_model: Torrent, seeders: list[LtSeeder]) -> TorrentHandle:
    """
    The torrent, added to the client with no trackers, and the libtorrent seeders as peers,
    once it's running
    """
    t = client.add(torrent_model, trackers=[], known_peers=[s.addr for s in seeders])
    await t.wait_state(TorrentState.RUNNING)
    return t
