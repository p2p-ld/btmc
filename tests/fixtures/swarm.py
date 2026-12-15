import socket
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any

import anyio
import pytest
from anyio.streams.buffered import BufferedByteStream
from torrent_models import Torrent

from btmc import Peer
from btmc.protocol.events import Event
from btmc.protocol.messages import (
    AnnounceResponse,
    Bitfield,
    BitfieldMessage,
    Handshake,
    PeerMessage,
)
from btmc.protocol.peer_picker import PeerPicker
from btmc.protocol.piece_picker import PiecePicker
from btmc.protocol.shared import Shared
from btmc.protocol.swarm import Swarm, SwarmState
from btmc.protocol.tracker import announce
from btmc.types import Addr, DomainAddr

from .peer import MakePipe
from .tracker import MiniTracker

__all__ = ["Connect", "connect", "failing_announces", "names", "new_swarm", "swarm"]

type Connect = Callable[..., Awaitable[tuple[Peer, BufferedByteStream]]]


@pytest.fixture
async def new_swarm(
    request: pytest.FixtureRequest,
    torrent_model: Torrent,
    picker: PiecePicker,
    peer_picker: PeerPicker,
    shared: Shared,
) -> Swarm:
    """
    A swarm for the torrent, with no trackers, that isn't running yet,
    fetching the :func:`.picker`'s pieces from the peers the :func:`.peer_picker` picks.
    Parametrize indirectly with a dict of kwargs
    """
    options = {"trackers": [], **getattr(request, "param", {})}
    return Swarm(torrent_model, picker, peer_picker, shared, **options)


@pytest.fixture
async def swarm(new_swarm: Swarm) -> AsyncIterator[Swarm]:
    """The :func:`.new_swarm`, running"""
    async with anyio.create_task_group() as tg:
        tg.start_soon(new_swarm.run)
        await new_swarm.wait_state(SwarmState.RUNNING)
        yield new_swarm
        await new_swarm.stop()


@pytest.fixture
def names(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Host names that resolve, from a dict to parametrize indirectly with, of each name to
    the IP it points to, or what goes wrong looking it up. Other names don't resolve.
    """
    names: dict[str, str | Exception] = request.param

    async def resolve(self: DomainAddr) -> Addr:
        ip = names.get(self.name)
        if ip is None:
            raise socket.gaierror(socket.EAI_NONAME, "not found")
        return Addr.parse(ip, self.port)

    monkeypatch.setattr(DomainAddr, "resolve", resolve)


@pytest.fixture
def failing_announces(monkeypatch: pytest.MonkeyPatch, tracker: MiniTracker) -> None:
    """Something unexpected goes wrong announcing to the tracker over HTTP, but not over UDP"""

    async def failing(url: str, *args: Any, **kwargs: Any) -> AnnounceResponse:
        if url == tracker.urls.http:
            raise RuntimeError("bug")
        return await announce(url, *args, **kwargs)

    monkeypatch.setattr("btmc.protocol.swarm.announce", failing)


@pytest.fixture
def connect(swarm: Swarm, make_pipe: MakePipe) -> Connect:
    """
    Connects a peer at 10.0.0.1 on a port to the :func:`.swarm`, which sends its bitfield:
    every piece, or just ``has``. Returns our peer, and the remote's end of the connection,
    once it has read our handshake and the swarm has taken the bitfield.
    """

    async def connect(port: int, has: list[int] | None = None) -> tuple[Peer, BufferedByteStream]:
        connection, remote = make_pipe()
        addr = Addr.parse("10.0.0.1", port)
        handshake = Handshake(swarm.info_hashes[0], bytes([port]) * 20)
        assert swarm.accept_connection(connection, addr, handshake)
        peer = swarm.peers[addr]
        taken = anyio.Event()

        def took(_: Peer, msg: PeerMessage) -> None:
            if isinstance(msg, BitfieldMessage):
                taken.set()

        # added after the swarm's own callback, so it's called once the swarm has handled it
        peer.add_callback(Event.MESSAGE, took)
        await remote.receive_exactly(Handshake.LENGTH)
        if has is None:
            bits = Bitfield.full(swarm.n_pieces)
        else:
            bits = Bitfield.from_pieces(swarm.n_pieces, has)
        await remote.send(BitfieldMessage(bits).encode())
        await taken.wait()
        peer.remove_callback(Event.MESSAGE, took)
        return peer, remote

    return connect
