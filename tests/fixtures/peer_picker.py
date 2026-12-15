from collections.abc import Callable, Iterator
from dataclasses import dataclass

import anyio
import pytest
from torrent_models import Torrent

from btmc.protocol.events import Event
from btmc.protocol.peer import CloseReason, Peer, PeerState
from btmc.protocol.peer_picker import PeerPicker
from btmc.protocol.piece_picker import PiecePicker
from btmc.protocol.shared import Shared
from btmc.types import Addr

__all__ = ["FakeClock", "MakePeer", "clock", "make_peer", "peer_picker"]

type MakePeer = Callable[..., Peer]


@dataclass
class FakeClock:
    now: float


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> FakeClock:
    """Stops the clock that ``anyio.current_time`` reads, until the test moves it on"""
    clock = FakeClock(1000)
    monkeypatch.setattr(anyio, "current_time", lambda: clock.now)
    return clock


@pytest.fixture
def peer_picker(
    torrent_model: Torrent, picker: PiecePicker, shared: Shared
) -> Iterator[PeerPicker]:
    """
    A peer picker for the torrent, knowing no peers yet, wired like its torrent's:
    sharing its bans and hearing about bans, and telling the :func:`.picker` about parole
    """
    peer_picker = PeerPicker(torrent_model, shared)
    peer_picker.add_callback(Event.BAN, shared.ban)
    peer_picker.add_callback(Event.PAROLED, picker.paroled)
    peer_picker.add_callback(Event.PAROLE_ENDED, picker.parole_ended)
    shared.add_callback(Event.BAN, peer_picker.banned)
    yield peer_picker
    shared.remove_callback(Event.BAN, peer_picker.banned)


@pytest.fixture
def make_peer(torrent_model: Torrent, shared: Shared, peer_picker: PeerPicker) -> MakePeer:
    """
    Makes connections to tell the :func:`.peer_picker` about, which never run:
    to a peer at an address, made ``connected``, and closed and stopped for a ``reason``,
    or still open without one
    """

    def make(addr: Addr, reason: CloseReason | None = None, *, connected: bool = False) -> Peer:
        now = anyio.current_time()
        peer = Peer(addr, peer_picker.info_hashes[0], torrent_model.layout.n_pieces, shared, now)
        if connected:
            peer.connected_at = now
            peer._set_state(PeerState.CONNECTED)
        if reason is not None:
            peer.close(reason)
            peer._set_state(PeerState.STOPPED)
        return peer

    return make
