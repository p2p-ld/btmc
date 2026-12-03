import errno
import math
from collections.abc import AsyncIterator, Callable, Iterator

import anyio
import pytest
from anyio.streams.buffered import BufferedByteStream
from anyio.streams.memory import MemoryObjectReceiveStream, MemoryObjectSendStream
from anyio.streams.stapled import StapledObjectStream

from btmc import Peer
from btmc.protocol.messages import Handshake
from btmc.protocol.peer import CloseReason, PeerState
from btmc.protocol.shared import Shared
from btmc.types import Addr

__all__ = [
    "ADDR",
    "INFO_HASH",
    "THEIR_ID",
    "MakePipe",
    "make_pipe",
    "new_peer",
    "out_of_files",
    "peer",
    "pipe",
    "remote",
]

THEIR_ID = b"B" * 20
INFO_HASH = bytes(range(20))
"""The info hash of a :func:`.peer`'s torrent, which has 10 pieces"""
ADDR = Addr.parse("10.0.0.1", 6881)
"""The address of a :func:`.peer`"""

type MakePipe = Callable[[], tuple[BufferedByteStream, BufferedByteStream]]


@pytest.fixture
def make_pipe() -> Iterator[MakePipe]:
    """local and remote in-memory object streams"""
    streams: list[MemoryObjectSendStream[bytes] | MemoryObjectReceiveStream[bytes]] = []

    def make() -> tuple[BufferedByteStream, BufferedByteStream]:
        a_send, b_receive = anyio.create_memory_object_stream[bytes](math.inf)
        b_send, a_receive = anyio.create_memory_object_stream[bytes](math.inf)
        streams.extend([a_send, a_receive, b_send, b_receive])
        return (
            BufferedByteStream(StapledObjectStream(a_send, a_receive)),
            BufferedByteStream(StapledObjectStream(b_send, b_receive)),
        )

    yield make
    for stream in streams:
        stream.close()


@pytest.fixture
def pipe(make_pipe: MakePipe) -> tuple[BufferedByteStream, BufferedByteStream]:
    """A connection in memory: our end, and the :func:`.remote` end"""
    return make_pipe()


@pytest.fixture
def remote(pipe: tuple[BufferedByteStream, BufferedByteStream]) -> BufferedByteStream:
    """The far end of the :func:`.pipe`, where a :func:`.peer`'s peer is"""
    return pipe[1]


@pytest.fixture
async def new_peer(
    request: pytest.FixtureRequest,
    pipe: tuple[BufferedByteStream, BufferedByteStream],
    shared: Shared,
) -> Peer:
    """
    A peer connected to the :func:`.remote`, just now, that isn't running yet.
    Parametrize indirectly with
    * ``"incoming"`` for one that connected to us,
    * ``"unconnected"`` for one that connects itself.
    """
    connection, _ = pipe
    now = anyio.current_time()
    match getattr(request, "param", None):
        case "incoming":
            handshake = Handshake(INFO_HASH, THEIR_ID)
            return Peer.from_incoming(ADDR, handshake, 10, shared, now, connection)
        case "unconnected":
            return Peer(ADDR, INFO_HASH, 10, shared, now)
    return Peer(ADDR, INFO_HASH, 10, shared, now, connection)


@pytest.fixture
def out_of_files(monkeypatch: pytest.MonkeyPatch) -> None:
    """Connecting to a peer fails the way it does when we're out of file descriptors"""

    async def connect_tcp(*args: object) -> None:
        # like anyio's connect_tcp, which raises its own error from the one that stopped it
        raise OSError("All connection attempts failed") from OSError(
            errno.EMFILE, "Too many open files"
        )

    monkeypatch.setattr(anyio, "connect_tcp", connect_tcp)


@pytest.fixture
async def peer(new_peer: Peer) -> AsyncIterator[Peer]:
    """The :func:`.new_peer`, running, once it's started connecting"""
    async with anyio.create_task_group() as tg:
        tg.start_soon(new_peer.run)
        await new_peer.wait_state(PeerState.CONNECTING)
        yield new_peer
        new_peer.close(CloseReason.STOPPING)
