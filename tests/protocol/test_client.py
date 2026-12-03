import asyncio
import errno
import gc
import itertools
import json
import socket
import struct
import sys
import warnings
from collections import Counter, defaultdict
from ipaddress import ip_network
from unittest.mock import AsyncMock, Mock

import anyio
import pytest
from anyio.abc import SocketAttribute, SocketStream
from anyio.streams.buffered import BufferedByteStream

from btmc import Client, Config, Event, TorrentHandle, system
from btmc.config import ClientConfig, Connections, PathConfig, PeerConfig, TorrentConfig
from btmc.exceptions import ClientError, TorrentErrored, TorrentStopped
from btmc.protocol.client import ClientState
from btmc.protocol.messages import Handshake
from btmc.protocol.shared import BanReason
from btmc.protocol.torrent import TorrentState
from btmc.types import Addr
from btmc.utils import info_hashes

from ..fixtures import Stuck

pytestmark = pytest.mark.libtorrent


def senders_by_piece(block: Mock) -> dict[int, set[Addr]]:
    """Who sent the blocks of each piece, from a swarm's :attr:`.Event.BLOCK` callback"""
    senders = defaultdict(set)
    for (b, _, addr), _ in block.call_args_list:
        senders[b.piece].add(addr)
    return senders


async def test_http_iterative(client, torrent, seeders, tracker):
    """
    Fetching in rounds reuses the same connections,
    and spreads the work over both seeders
    """
    t = client.add(torrent, trackers=[[tracker.urls.http]])
    connected, block = Mock(), Mock()
    t.swarm.add_callback(Event.CONNECTED, connected)
    t.swarm.add_callback(Event.BLOCK, block)
    for batch in ([0], [t.n_pieces - 1], None):
        await client.fetch(t, batch)
        assert connected.call_count == 2
    received = Counter()
    for (_, data, addr), _ in block.call_args_list:
        received[addr] += len(data)
    assert set(received) == {s.addr for s in seeders}
    assert all(received.values())
    assert torrent.check(t.store.root)


async def test_udp(client, torrent, seeders, tracker):
    t = client.add(torrent, trackers=[[tracker.urls.udp]])
    await client.fetch(t)
    assert torrent.check(t.store.root)


async def test_resume(client, config, seeded, torrent):
    """
    A second client using the same directories already has everything,
    from the resume file, without checking the data
    """
    await client.fetch(seeded)
    async with Client(config=config) as second:
        t = second.add(torrent, trackers=[])
        checking = Mock()
        t.add_callback(TorrentState.CHECKING, checking)
        await second.fetch(t)
    assert t.downloaded == 0
    checking.assert_not_called()


@pytest.mark.parametrize("version", ["hybrid"], indirect=True)
@pytest.mark.parametrize("swarm", ["v1", "v2"])
async def test_hybrid_single_version_peer(client, torrent, tracker, fake_seeder, swarm):
    """
    We can fetch a hybrid torrent from a peer that only knows one of its info hashes,
    and is only in that swarm, like a v1-only or v2-only client would be
    """
    v2_hash, v1_hash = info_hashes(torrent)
    info_hash = {"v1": v1_hash, "v2": v2_hash}[swarm]
    fake = await fake_seeder(torrent, accept={info_hash})
    tracker.only = {v1_hash: set(), v2_hash: set()}
    tracker.only[info_hash] = {fake.port}
    tracker.announce(info_hash, fake.peer_id, "127.0.0.1", fake.port, "started")

    t = client.add(torrent, trackers=[[tracker.urls.http]])
    await client.fetch(t)
    assert torrent.check(t.store.root)
    assert fake.refused == 0


@pytest.mark.parametrize(
    "config",
    # every peer here is on 127.0.0.1
    [{"peers": PeerConfig(pipeline_depth=1, connections=Connections(ip=None))}],
    indirect=True,
)
@pytest.mark.parametrize("version", ["hybrid"], indirect=True)
async def test_hybrid_mixed(client, torrent, seeders, tracker, fake_seeder):
    """
    libtorrent seeders in both of a hybrid's swarms, and a v1-only peer in the v1 swarm:
    peers in both swarms get the v2 info hash, and the v1-only peer gets the v1 one.
    Asking each peer for one block at a time, pieces are made of blocks from both swarms.
    """
    v2_hash, v1_hash = info_hashes(torrent)
    fake = await fake_seeder(torrent, accept={v1_hash})
    tracker.announce(v1_hash, fake.peer_id, "127.0.0.1", fake.port, "started")

    t = client.add(torrent, trackers=[[tracker.urls.http]])
    block = Mock()
    t.swarm.add_callback(Event.BLOCK, block)
    await client.fetch(t)
    used = {addr: peer.info_hash for addr, peer in t.swarm.peers.items()}
    assert torrent.check(t.store.root)
    assert fake.refused == 0
    assert used == {seeders[0].addr: v2_hash, seeders[1].addr: v2_hash, fake.addr: v1_hash}
    lt_addrs = {s.addr for s in seeders}
    assert any(fake.addr in s and s & lt_addrs for s in senders_by_piece(block).values())


@pytest.mark.parametrize("config", [{"peers": PeerConfig(pipeline_depth=1)}], indirect=True)
async def test_piece_from_two_peers(client, seeded, seeders):
    """Asking each peer for one block at a time, pieces are made of blocks from both seeders"""
    block = Mock()
    seeded.swarm.add_callback(Event.BLOCK, block)
    # once both peers have unchoked us, every piece is split between them,
    # so a few pieces are enough to get past one peer unchoking us first
    await client.fetch(seeded, range(4))
    assert {s.addr for s in seeders} in senders_by_piece(block).values()


@pytest.mark.bans
async def test_corrupt_peer(client, torrent, seeders, fake_seeder):
    """A peer sending bad data gets banned, and the peer sending good data doesn't"""
    fake = await fake_seeder(torrent, accept=set(info_hashes(torrent)), corrupt=True)
    good = seeders[0].addr
    t = client.add(torrent, trackers=[], known_peers=[fake.addr, good])
    await client.fetch(t)
    assert torrent.check(t.store.root)
    assert t.hash_failures
    assert t.shared.is_banned(fake.addr)
    assert not t.shared.is_banned(good)


@pytest.mark.parametrize("config", [{"peers": PeerConfig(pipeline_depth=1)}], indirect=True)
@pytest.mark.bans
async def test_corrupt_peer_in_shared_pieces(client, torrent, seeders, fake_seeder):
    """
    When pieces mix blocks from a peer sending bad data and a peer sending good data,
    they're fetched again until they pass, and only the bad peer is banned
    """
    fake = await fake_seeder(torrent, accept=set(info_hashes(torrent)), corrupt=True)
    good = seeders[0].addr
    t = client.add(torrent, trackers=[], known_peers=[fake.addr, good])
    block = Mock()
    t.swarm.add_callback(Event.BLOCK, block)
    # a few pieces, so that some are shared, as in test_piece_from_two_peers
    await client.fetch(t, range(4))
    assert {fake.addr, good} in senders_by_piece(block).values()
    assert t.shared.is_banned(fake.addr)
    assert not t.shared.is_banned(good)


async def test_peer_drops_partway(client, torrent, seeders, fake_seeder):
    """
    A peer that closes the connection with requests unanswered isn't banned,
    and what it was asked for is fetched from another peer
    """
    fake = await fake_seeder(torrent, accept=set(info_hashes(torrent)), drop_after=1)
    good = seeders[0].addr
    t = client.add(torrent, trackers=[], known_peers=[fake.addr, good])
    block = Mock()
    t.swarm.add_callback(Event.BLOCK, block)
    await client.fetch(t)
    assert torrent.check(t.store.root)
    assert any(addr == fake.addr for (_, _, addr), _ in block.call_args_list)
    assert not t.shared.is_banned(fake.addr)


@pytest.mark.parametrize(
    "config", [{"client": ClientConfig(listen_host="127.0.0.1", port=0)}], indirect=True
)
async def test_incoming(client, torrent, version, one_torrent, seeders):
    """With no trackers or known peers, we get the data from a peer that connects to us"""
    connected = Mock()
    one_torrent.swarm.add_callback(Event.CONNECTED, connected)
    task = asyncio.create_task(client.fetch(one_torrent))
    seeders[0].handles[version].connect_peer(("127.0.0.1", client.port))
    await task
    connected.assert_called_once()
    assert torrent.check(one_torrent.store.root)


@pytest.mark.parametrize(
    "config", [{"client": ClientConfig(listen_host="127.0.0.1", port=0)}], indirect=True
)
async def test_stopping_closes_connections_waiting_for_a_handshake(config):
    """A connection that hasn't sent its handshake when the client stops is closed"""
    async with (
        Client(config=config) as client,
        await anyio.connect_tcp("127.0.0.1", client.port) as remote,
    ):
        # the client takes the connection, and waits for the handshake
        await anyio.wait_all_tasks_blocked()
        await client.stop()
        with anyio.fail_after(1), pytest.raises(anyio.EndOfStream):
            await remote.receive()


@pytest.mark.parametrize(
    "config",
    [
        {
            "client": ClientConfig(
                listen_host="127.0.0.1", port=0, ip_blocklist=[ip_network("127.0.0.0/8")]
            )
        }
    ],
    indirect=True,
)
@pytest.mark.network_policy
async def test_incoming_from_blocked_address(config):
    """A connection from a blocked address is closed without waiting for its handshake"""
    async with (
        Client(config=config) as client,
        await anyio.connect_tcp("127.0.0.1", client.port) as remote,
    ):
        with anyio.fail_after(1), pytest.raises(anyio.EndOfStream):
            await remote.receive()


async def test_fetch_timeout(client, one_torrent):
    """
    With no peers, fetch gives up after its timeout, and the pieces are still wanted,
    so they're fetched once there are peers
    """
    start = anyio.current_time()
    with pytest.raises(TimeoutError):
        await client.fetch(one_torrent, [0], timeout=0.2)
    assert anyio.current_time() - start >= 0.2
    assert one_torrent.picker.is_wanted(0)


@pytest.mark.parametrize("version", ["hybrid"], indirect=True)
async def test_add_returns_same_torrent(client, torrent, tmp_path):
    """Adding a torrent twice gives the same one, which we can get by any info hash"""
    t = client.add(torrent, trackers=[])
    assert client.add(torrent) is t
    assert client.get(torrent.v1_infohash) is t
    assert client.get(torrent.v2_infohash) is t
    assert client.get(info_hashes(torrent)[0]) is t
    assert client.torrents == [t]
    assert t.store.root == (tmp_path / torrent.v2_infohash).resolve()


async def test_remove(client, one_torrent):
    """Removing a torrent stops it, and fails anything waiting on it"""
    waiting = asyncio.create_task(client.fetch(one_torrent, [0]))
    await asyncio.sleep(0)
    await client.remove(one_torrent.name)
    with pytest.raises(TorrentStopped):
        await waiting
    assert client.get(one_torrent.name) is None


@pytest.mark.parametrize("stuck", list(Stuck))
@pytest.mark.parametrize("how", ["remove", "stop client"])
async def test_stopping_closes_stuck_connections(client, torrent, fake_seeder, stuck, how):
    """
    Removing a torrent, or stopping the client, closes the torrent's connections at once,
    as the peer sees it, even ones waiting on a peer that's gone quiet,
    long before they'd time out. The client can be stopped from any task, in a time limit.
    """
    fake = await fake_seeder(torrent, accept=set(info_hashes(torrent)), stuck=stuck)
    t = client.add(torrent, trackers=[], known_peers=[fake.addr])
    fetching = asyncio.create_task(client.fetch(t))
    async with fake.counted:
        await fake.counted.wait_for(
            lambda: fake.open == 1 and (stuck is Stuck.HANDSHAKE or fake.requests > 0)
        )

    with anyio.fail_after(1):
        if how == "remove":
            await client.remove(t.name)
        else:
            await client.stop()
        async with fake.counted:
            await fake.counted.wait_for(lambda: fake.open == 0)
    with pytest.raises(TorrentStopped):
        await fetching


async def test_many_torrents(client, torrents, seeders):
    """One client fetches several torrents at once, with one peer id"""
    added = [client.add(torrent) for torrent in torrents.values()]
    await asyncio.gather(*(client.fetch(t) for t in added))
    for t in added:
        assert t.shared.peer_id == client.peer_id
        assert t.torrent.check(t.store.root)


async def test_errored_torrent(client, torrents, seeders):
    """
    A torrent that errors doesn't stop the client,
    and is removed so that it can be re-added
    """
    broken, fine = (client.add(t) for t in list(torrents.values())[:2])

    async def full(*args: object) -> None:
        raise OSError(errno.ENOSPC, "No space left on device")

    broken.store.write = full  # type: ignore[method-assign]
    with pytest.raises(TorrentErrored):
        await client.fetch(broken, [0])
    await client.fetch(fine)
    assert client.running
    assert broken.state is TorrentState.ERRORED
    assert client.get(broken.name) is None
    again = client.add(broken.torrent)
    assert again is not broken
    await client.fetch(again)


async def test_shared_fetches(client, seeded):
    """Two callers fetching overlapping pieces at once download each piece once"""
    await asyncio.gather(
        client.fetch(seeded, list(range(100))), client.fetch(seeded, list(range(50, 150)))
    )
    pieces = [seeded.layout.piece_range(i) for i in range(150)]
    assert seeded.downloaded == sum(piece.size - piece.padding for piece in pieces)
    assert all(i in seeded.picker.have for i in range(150))


async def test_added_and_removed(client, torrent):
    """The client says when a torrent is added and removed, once each"""
    added: list[TorrentHandle] = []
    removed: list[TorrentHandle] = []
    client.add_callback(Event.ADDED, added.append)
    client.add_callback(Event.REMOVED, removed.append)
    t = client.add(torrent, trackers=[])
    client.add(torrent)
    assert added == [t]
    assert removed == []
    await client.remove(t.name)
    # the torrent finishing running afterwards doesn't count again
    await asyncio.sleep(0.1)
    assert removed == [t]


async def test_want_and_have(client, seeded):
    """Wanting pieces doesn't wait for them, and have says which arrived"""
    client.want(seeded, [0, 1])
    assert list(client.have(seeded)) == []
    await client.fetch(seeded, [0, 1])
    assert list(client.have(seeded)) == [0, 1]
    # a copy, so changing it doesn't change what the torrent has
    client.have(seeded).add(5)
    assert 5 not in client.have(seeded)


async def test_remove_tells_trackers(client, torrent, seeders, tracker):
    """Removing a torrent closes its connections and tells its trackers it stopped"""
    t = client.add(torrent, trackers=[[tracker.urls.http]])
    await client.fetch(t, [0])
    assert t.swarm.peers
    assert tracker.swarms_of(client.peer_id) == set(t.info_hashes)
    await client.remove(t.name)
    assert not t.swarm.peers
    assert not tracker.swarms_of(client.peer_id)


@pytest.mark.bans
async def test_state_file(torrent, tmp_path):
    """The client loads banned peers when it starts, and saves them when it closes"""
    path = tmp_path / "state.json"
    path.write_text(json.dumps({"banned": [["10.0.0.1", 1]]}))
    config = Config(paths=PathConfig(download_dir=tmp_path, state_file=path))
    async with Client(config=config) as client:
        t = client.add(torrent, trackers=[])
        assert t.shared.is_banned(Addr.parse("10.0.0.1", 1))
        t.shared.ban(Addr.parse("10.0.0.2", 2), BanReason.BAD_DATA)
    assert json.loads(path.read_text()) == {"banned": [["10.0.0.1", 1], ["10.0.0.2", 2]]}


@pytest.mark.skipif(sys.platform == "win32", reason="no open file limit to raise on Windows")
@pytest.mark.limits
async def test_room_for_open_files(tmp_path, monkeypatch):
    """
    Starting, the client makes room for its connections, the incoming connections waiting
    for their handshake, and torrents' open files, on top of what's open already
    """
    import resource

    config = Config(
        paths=PathConfig(download_dir=tmp_path),
        peers=PeerConfig(connections=Connections(client=10), max_handshaking=2),
        torrents=TorrentConfig(max_open_files=3),
    )
    monkeypatch.setattr(resource, "getrlimit", lambda _: (1, 100_000))
    set_to: list[tuple[int, int]] = []
    monkeypatch.setattr(resource, "setrlimit", lambda _, limits: set_to.append(limits))
    open_now = system.open_files()
    async with Client(config=config):
        pass
    assert set_to == [(open_now + 10 + 2 + 3, 100_000)]


@pytest.mark.skipif(sys.platform == "win32", reason="no open file limit to raise on Windows")
@pytest.mark.limits
async def test_no_room_for_open_files(tmp_path, monkeypatch):
    """A client the system won't allow enough open files for doesn't start, saying why"""
    import resource

    def refuse(*args: object) -> None:
        raise ValueError("not allowed to raise maximum limit")

    monkeypatch.setattr(resource, "getrlimit", lambda _: (1, 100_000))
    monkeypatch.setattr(resource, "setrlimit", refuse)
    client = Client(config=Config(paths=PathConfig(download_dir=tmp_path)))
    with pytest.raises(ClientError, match="max_open_files"):
        await client.start()
    assert not client.running


async def test_start_and_stop(torrent, tmp_path):
    """
    A client can be started and stopped without being a contextmanager, and started again
    once it's stopped, without the torrents it had, but not while it's running
    """
    client = Client(config=Config(paths=PathConfig(download_dir=tmp_path)))
    assert client.state is ClientState.STOPPED
    await client.start()
    assert client.state is ClientState.RUNNING
    try:
        t = client.add(torrent, trackers=[])
        with pytest.raises(RuntimeError):
            await client.start()
    finally:
        await client.stop()
    assert client.state is ClientState.STOPPED
    await client.stop()
    assert client.torrents == []
    assert client._shared is not None and client._shared.http.is_closed
    assert not t.swarm.peers
    with pytest.raises(RuntimeError):
        client.add(torrent, trackers=[])

    await client.start()
    try:
        again = client.add(torrent, trackers=[])
        assert again is not t
        assert client.torrents == [again]
    finally:
        await client.stop()
    assert client.state is ClientState.STOPPED
    assert client._shared.http.is_closed


@pytest.mark.parametrize(
    "config", [{"client": ClientConfig(listen_host="127.0.0.1", port=0)}], indirect=True
)
async def test_reset_connection(client, one_torrent):
    """A connection reset as soon as it's made doesn't stop the client taking others"""
    one_torrent.want([0])
    # extreme edge case where resource warnings are effectively unavoidable
    # on macOS, setting TCP_NODELAY on a connection that's been reset fails, and anyio's
    # accept doesn't close the socket then, so it's closed when it's garbage collected.
    # (the exception and its traceback carry a reference to the socket).
    # this is fine at runtime, the filter here is bc tests treat resource warnings as errors.
    # anything left over from before is collected outside the filter, so it still fails
    gc.collect()
    with warnings.catch_warnings():
        # only raw sockets: ours are wrapped in streams, which warn about unclosed transports
        warnings.filterwarnings(
            "ignore", message=r"unclosed <socket\.socket", category=ResourceWarning
        )
        for _ in range(2):
            sock = socket.create_connection(("127.0.0.1", client.port))
            # closing with a zero linger sends a reset
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            sock.close()
            await anyio.sleep(0.1)
        # the leaked sockets are in a reference cycle, so only the collector frees them
        gc.collect()
    async with BufferedByteStream(await anyio.connect_tcp("127.0.0.1", client.port)) as stream:
        await stream.send(Handshake(one_torrent.info_hashes[0], b"B" * 20).encode())
        handshake = Handshake.decode(await stream.receive_exactly(Handshake.LENGTH))
    assert handshake.peer_id == client.peer_id


async def test_reset_before_its_address_is_read(client):
    """
    A connection reset after it's accepted, but before the client reads who it's from,
    has no address any more. It's closed like any other we don't take.
    """
    with socket.create_server(("127.0.0.1", 0)) as server:
        remote = socket.create_connection(server.getsockname())
        sock, _ = server.accept()
    stream = await SocketStream.from_socket(sock)
    # closing with a zero linger sends a reset
    remote.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    remote.close()
    await client._incoming(Mock(accept=AsyncMock(return_value=stream)))
    assert stream.extra(SocketAttribute.raw_socket).fileno() == -1


@pytest.mark.parametrize(
    "config",
    [
        {
            "client": ClientConfig(listen_host="127.0.0.1", port=0),
            "peers": PeerConfig(max_handshaking=2),
        }
    ],
    indirect=True,
)
@pytest.mark.limits
async def test_connections_waiting_for_a_handshake(client, one_torrent):
    """
    Only so many connections that haven't sent a handshake are accepted at once,
    apart from the limit on peers' connections. More wait to be accepted until one is done.
    """
    # FIXME: hack to wait on torrent running pending better fixtures.
    one_torrent.want([0])
    await one_torrent.wait_state(TorrentState.RUNNING)
    shared = client._shared
    silent = [await anyio.connect_tcp("127.0.0.1", client.port) for _ in range(3)]
    with anyio.fail_after(1):
        while shared.handshaking.statistics().tasks_waiting < 1:
            await anyio.sleep(0.01)
    assert shared.handshaking.borrowed_tokens == 2
    assert shared.connections.borrowed_tokens == 0
    for stream in silent:
        await stream.aclose()
    async with BufferedByteStream(await anyio.connect_tcp("127.0.0.1", client.port)) as stream:
        await stream.send(Handshake(one_torrent.info_hashes[0], b"B" * 20).encode())
        handshake = Handshake.decode(await stream.receive_exactly(Handshake.LENGTH))
    assert handshake.peer_id == client.peer_id


@pytest.mark.parametrize(
    "config",
    [{"client": ClientConfig(accept_backoff=0.1, max_accept_backoff=0.3)}],
    indirect=True,
)
async def test_accept_backoff(client):
    """
    When we're out of what connections need, like file descriptors, we wait before accepting
    again, twice as long each time in a row up to the most, until one is accepted.
    A connection failing as it's accepted is skipped without waiting.
    """
    accepted = AsyncMock(extra=Mock(side_effect=anyio.TypedAttributeLookupError))
    results = iter(
        [
            OSError(errno.EMFILE, "Too many open files"),
            OSError(errno.EMFILE, "Too many open files"),
            OSError(errno.ECONNABORTED, "Software caused connection abort"),
            OSError(errno.EMFILE, "Too many open files"),
            accepted,
            OSError(errno.EMFILE, "Too many open files"),
        ]
    )
    done = anyio.Event()
    attempts = []

    async def accept() -> AsyncMock:
        attempts.append(anyio.current_time())
        result = next(results, None)
        if result is None:
            done.set()
            await anyio.Event().wait()
        if isinstance(result, OSError):
            raise result
        return result

    async with anyio.create_task_group() as tg:
        tg.start_soon(client._serve, Mock(accept=accept), tg)
        await done.wait()
        tg.cancel_scope.cancel()
    waits = [later - earlier for earlier, later in itertools.pairwise(attempts)]
    for waited, expected in zip(waits, [0.1, 0.2, 0, 0.3, 0, 0.1], strict=True):
        assert expected <= waited < expected + 0.09
    accepted.aclose.assert_awaited()


@pytest.mark.parametrize(
    "config", [{"client": ClientConfig(listen_host="127.0.0.1", port=0)}], indirect=True
)
async def test_failing_incoming_connection(client, one_torrent, monkeypatch, caplog):
    """
    Something unexpected going wrong with one incoming connection is logged,
    and closes only that connection: the client takes the next one
    """
    # a torrent turns connections away until it's running
    one_torrent.want([0])
    await one_torrent.wait_state(TorrentState.RUNNING)
    get = client.get
    calls = 0

    def fails_once(info_hash: bytes) -> TorrentHandle | None:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError("a bug")
        return get(info_hash)

    monkeypatch.setattr(client, "get", fails_once)
    handshake = Handshake(one_torrent.info_hashes[0], b"B" * 20).encode()
    async with BufferedByteStream(await anyio.connect_tcp("127.0.0.1", client.port)) as failing:
        await failing.send(handshake)
        with pytest.raises((anyio.IncompleteRead, anyio.EndOfStream)):
            await failing.receive_exactly(Handshake.LENGTH)
    assert "Unhandled exception handling an incoming connection" in caplog.text
    async with BufferedByteStream(await anyio.connect_tcp("127.0.0.1", client.port)) as stream:
        await stream.send(handshake)
        answer = Handshake.decode(await stream.receive_exactly(Handshake.LENGTH))
    assert answer.peer_id == client.peer_id


async def test_failed_start_closes(tmp_path):
    """If starting fails partway, what was opened so far is closed, and the _error goes to start"""
    path = tmp_path / "state.json"
    # so the state file can't be opened
    path.mkdir()
    config = Config(
        client=ClientConfig(listen_host="127.0.0.1", port=0),
        paths=PathConfig(download_dir=tmp_path, state_file=path),
    )
    client = Client(config=config)
    with pytest.raises(IsADirectoryError):
        await client.start()
    assert client._shared is not None and client._shared.http.is_closed
    assert not client.running
    # and nowhere else, so stopping has nothing to raise
    await client.stop()


@pytest.mark.parametrize(
    "config", [{"peers": PeerConfig(connections=Connections(client=1))}], indirect=True
)
@pytest.mark.limits
async def test_connection_limit(client, torrents, seeders):
    """
    With one connection for the whole client, the torrents take turns with it:
    the one that wants pieces takes it from the ones that are done
    """
    peers = [s.addr for s in seeders]
    added = [client.add(torrent, trackers=[], known_peers=peers) for torrent in torrents.values()]
    connected = [Mock() for _ in added]
    for t, callback in zip(added, connected):
        t.swarm.add_callback(Event.CONNECTED, callback)
    await asyncio.gather(*(client.fetch(t) for t in added))
    assert all(callback.called for callback in connected)
    assert all(t.torrent.check(t.store.root) for t in added)
