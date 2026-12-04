"""
The swarm, running, with remote peers connected over in-memory connections,
and its decisions about connecting and announcing
"""

import itertools
import socket
from ipaddress import ip_network
from unittest.mock import AsyncMock, Mock, patch

import anyio
import pytest
from anyio.streams.buffered import BufferedByteStream
from torrent_models.types.v2 import BLOCK_SIZE as B

from btmc.config import (
    Announces,
    ClientConfig,
    Connections,
    PeerConfig,
    SwarmConfig,
    TorrentConfig,
    TrackerConfig,
)
from btmc.protocol.events import Event
from btmc.protocol.messages import (
    AnnounceResponse,
    Choke,
    Handshake,
    Interested,
    KeepAlive,
    PeerMessage,
    Piece,
    Request,
    Unchoke,
)
from btmc.protocol.peer import CloseReason, Peer, PeerState
from btmc.protocol.picker import PiecePicker
from btmc.protocol.shared import BanReason
from btmc.protocol.swarm import Swarm, SwarmState
from btmc.types import Addr, AnyAddr, Block, DomainAddr

announcing = pytest.mark.parametrize("new_swarm", [{"trackers": None}], indirect=True)
"""For a swarm that announces to the torrent's own trackers, the test tracker's"""


async def assert_sent(remote: BufferedByteStream, *messages: PeerMessage) -> None:
    """The next thing the remote reads is these messages"""
    expected = b"".join(msg.encode() for msg in messages)
    assert await remote.receive_exactly(len(expected)) == expected


async def test_callbacks(swarm, connect):
    """Callbacks are added and removed per event, and there's no adding one for an unknown event"""
    swarm.picker.want([5])
    connected: list[Peer] = []
    swarm.add_callback(Event.CONNECTED, connected.append)
    peer, _ = await connect(1)
    swarm.remove_callback(Event.CONNECTED, connected.append)
    await connect(2)
    assert connected == [peer]
    with pytest.raises(ValueError):
        swarm.add_callback("nope", connected.append)  # type: ignore[call-overload]


async def test_disconnected_once_the_peer_is_gone(swarm, connect):
    """When a connected peer leaves, we hear about it once the swarm has let it go"""
    swarm.picker.want([5])
    in_swarm: list[bool] = []
    swarm.add_callback(Event.DISCONNECTED, lambda peer: in_swarm.append(peer.addr in swarm.peers))
    peer, remote = await connect(1)
    await remote.aclose()
    await peer.wait_state(PeerState.STOPPED)
    assert in_swarm == [False]


async def test_requests_in_the_order_pieces_are_wanted(swarm, connect):
    swarm.picker.want([5, 6, 1, 2])
    _, remote = await connect(1)
    await assert_sent(remote, Interested())
    await remote.send(Unchoke().encode())
    await assert_sent(
        remote,
        Request(5, 0, B),
        Request(5, B, B),
        Request(6, 0, B),
        Request(6, B, B),
        Request(1, 0, B),
        Request(1, B, B),
        Request(2, 0, B),
        Request(2, B, B),
    )


async def test_only_what_the_peer_has(swarm, connect):
    swarm.picker.want([5, 6])
    _, remote = await connect(1, has=[6])
    await remote.send(Unchoke().encode())
    await assert_sent(remote, Interested(), Request(6, 0, B), Request(6, B, B))


async def test_only_peers_with_new_pieces_are_told(swarm, connect):
    swarm.picker.want([5])
    peer, remote = await connect(1, has=[6])
    await remote.send(Unchoke().encode())
    await anyio.wait_all_tasks_blocked()
    assert not peer.interested
    swarm.picker.want([6])
    await assert_sent(remote, Interested(), Request(6, 0, B), Request(6, B, B))


async def test_choked_requests_go_to_the_next_peer(swarm, connect):
    swarm.picker.want([5])
    _, remote_a = await connect(1)
    b, remote_b = await connect(2)
    await remote_a.send(Unchoke().encode())
    await assert_sent(remote_a, Interested(), Request(5, 0, B), Request(5, B, B))
    await remote_b.send(Unchoke().encode())
    await assert_sent(remote_b, Interested())
    await anyio.wait_all_tasks_blocked()
    assert not b.requests
    await remote_a.send(Choke().encode())
    await assert_sent(remote_b, Request(5, 0, B), Request(5, B, B))


async def test_blocks_are_handed_on(swarm, connect):
    """Each block that arrives goes to the callbacks, with who sent it"""
    blocks: list[tuple[Block, bytes, Addr]] = []
    swarm.add_callback(Event.BLOCK, lambda *block: blocks.append(block))
    swarm.picker.want([5])
    peer, remote = await connect(1)
    await remote.send(Unchoke().encode())
    await assert_sent(remote, Interested(), Request(5, 0, B), Request(5, B, B))
    await remote.send(Piece(5, B, b"b" * B).encode() + Piece(5, 0, b"a" * B).encode())
    await anyio.wait_all_tasks_blocked()
    assert blocks == [
        (Block(5, B, B), b"b" * B, peer.addr),
        (Block(5, 0, B), b"a" * B, peer.addr),
    ]


async def test_failed_piece_is_asked_for_again(swarm, connect):
    swarm.picker.want([5])
    _, remote = await connect(1)
    await remote.send(Unchoke().encode())
    await assert_sent(remote, Interested(), Request(5, 0, B), Request(5, B, B))
    await remote.send(Piece(5, 0, bytes(B)).encode() + Piece(5, B, bytes(B)).encode())
    await anyio.wait_all_tasks_blocked()
    # what the torrent does with the blocks
    for begin in (0, B):
        swarm.picker.received(Block(5, begin, B))
    swarm.picker.failed(5)
    await assert_sent(remote, Request(5, 0, B), Request(5, B, B))


@pytest.mark.parametrize(
    "config", [{"torrents": TorrentConfig(max_pieces_checking=1)}], indirect=True
)
@pytest.mark.limits
async def test_peers_are_asked_again_once_a_piece_makes_room(swarm, connect):
    """
    While the most pieces allowed are waiting for their check, no new piece is asked for,
    and one passing gets peers asked again
    """
    swarm.picker.want([5])
    peer, remote = await connect(1)
    await remote.send(Unchoke().encode())
    await assert_sent(remote, Interested(), Request(5, 0, B), Request(5, B, B))
    await remote.send(Piece(5, 0, bytes(B)).encode() + Piece(5, B, bytes(B)).encode())
    await anyio.wait_all_tasks_blocked()
    # what the torrent does with the blocks
    for begin in (0, B):
        swarm.picker.received(Block(5, begin, B))
    swarm.picker.want([6])
    assert not peer.requests
    swarm.picker.passed(5)
    await assert_sent(remote, Request(6, 0, B), Request(6, B, B))


@pytest.mark.bans
async def test_banned_peers(swarm, connect, shared, torrent_models):
    """
    A peer banned by any torrent is closed right away and leaves the swarm,
    and no swarm sharing the ban list connects to it again
    """
    others = [
        Swarm(t, PiecePicker(t.layout, shared.config), shared) for t in torrent_models.values()
    ]
    swarm.picker.want([5])
    peer, _ = await connect(1)
    for each in [swarm, *others]:
        each.add_candidate(peer.addr, each.info_hashes[0])
    shared.ban(peer.addr, BanReason.BAD_DATA)
    assert peer.close_reason is CloseReason.BANNED
    await peer.wait_state(PeerState.STOPPED)
    assert peer.addr not in swarm.peers
    for each in [swarm, *others]:
        assert peer.addr not in each._candidates
        each.add_candidate(peer.addr, each.info_hashes[0])
        assert peer.addr not in each._candidates


@pytest.mark.bans
async def test_malformed_messages_get_a_ban(swarm, connect):
    swarm.picker.want([5])
    peer, remote = await connect(1)
    # a choke with a body
    await remote.send((2).to_bytes(4) + b"\x00\x00")
    await peer.wait_state(PeerState.STOPPED)
    assert peer.close_reason is CloseReason.MALFORMED_MESSAGE
    assert swarm.shared.is_banned(peer.addr)


HTTP = "http://tracker.example/announce"
UDP = "udp://tracker.example:6969/announce"


@pytest.mark.parametrize(
    ("new_swarm", "expected"),
    [
        pytest.param({"trackers": [[HTTP]]}, [HTTP], id="http"),
        pytest.param({"trackers": [[UDP]]}, [UDP], id="udp"),
        pytest.param({"trackers": [["udp://tracker.example/announce"]]}, [], id="udp-no-port"),
        pytest.param({"trackers": [["ftp://tracker.example/announce"]]}, [], id="ftp"),
        pytest.param({"trackers": [[UDP], [HTTP, UDP]]}, [UDP, HTTP], id="deduplicate"),
    ],
    indirect=["new_swarm"],
)
@pytest.mark.validation
async def test_trackers(new_swarm, expected):
    """The trackers of every tier we can announce to, in order, once each"""
    assert new_swarm.trackers == expected


@pytest.mark.parametrize("incoming", [False, True], ids=["outgoing", "incoming"])
async def test_no_connections_before_running(new_swarm, incoming):
    new_swarm.picker.want([0])
    assert not new_swarm._should_connect(Addr.parse("10.0.0.9", 1), incoming=incoming)


@pytest.mark.parametrize(
    "config", [{"peers": PeerConfig(connections=Connections(torrent=2))}], indirect=True
)
@pytest.mark.parametrize("incoming", [False, True], ids=["outgoing", "incoming"])
@pytest.mark.limits
@pytest.mark.bans
async def test_should_connect(swarm, connect, incoming):
    """
    We connect with a peer, whichever side starts it, only while wanting pieces,
    with room for another connection, and if we aren't connected to it already or banned it
    """
    new = Addr.parse("10.0.0.9", 1)
    swarm.picker.want([0])
    assert swarm._should_connect(new, incoming=incoming)
    peer, _ = await connect(1)
    assert not swarm._should_connect(peer.addr, incoming=incoming)
    await connect(2)
    assert not swarm._should_connect(new, incoming=incoming)
    peer.close(CloseReason.STOPPING)
    await peer.wait_state(PeerState.STOPPED)
    assert swarm._should_connect(new, incoming=incoming)
    swarm.shared.ban(new, BanReason.BAD_DATA)
    assert not swarm._should_connect(new, incoming=incoming)
    swarm.picker.found([0])
    assert not swarm._should_connect(Addr.parse("10.0.0.10", 1), incoming=incoming)


@pytest.mark.parametrize(
    "config", [{"peers": PeerConfig(connections=Connections(client=1))}], indirect=True
)
@pytest.mark.limits
async def test_incoming_needs_a_place_now(swarm, pipe):
    """
    While the client's connection limit is full, a peer that connected to us isn't taken,
    rather than holding its connection while it waits for a place. One we'd connect to
    waits for a place before it connects, so it's started anyway.
    """
    swarm.picker.want([0])
    addr = Addr.parse("10.0.0.1", 1)
    connection, _ = pipe
    async with swarm.shared.connections:
        assert not swarm._should_connect(addr, incoming=True)
        assert swarm._should_connect(addr, incoming=False)
        handshake = Handshake(swarm.info_hashes[0], b"B" * 20)
        assert not swarm.accept_connection(connection, addr, handshake)
    assert swarm._should_connect(addr, incoming=True)


@pytest.mark.parametrize(
    "config", [{"peers": PeerConfig(connections=Connections(ip=1))}], indirect=True
)
@pytest.mark.parametrize("incoming", [False, True], ids=["outgoing", "incoming"])
@pytest.mark.limits
async def test_connections_per_ip(swarm, connect, incoming):
    """Only so many connections come from one IP address, whatever their ports"""
    swarm.picker.want([0])
    await connect(1)
    assert not swarm._should_connect(Addr.parse("10.0.0.1", 2), incoming=incoming)
    assert swarm._should_connect(Addr.parse("10.0.0.2", 2), incoming=incoming)


@pytest.mark.limits
async def test_one_connection_per_peer_id(swarm, connect, pipe):
    """A second connection from a peer we're connected to already closes, and the first stays"""
    swarm.picker.want([0])
    first, _ = await connect(1)
    addr = Addr.parse("10.0.0.2", 1)
    handshake = Handshake(swarm.info_hashes[0], first.remote_peer_id)
    connection, _ = pipe
    assert swarm.accept_connection(connection, addr, handshake)
    second = swarm.peers[addr]
    await second.wait_state(PeerState.STOPPING)
    assert second.close_reason is CloseReason.DUPLICATE
    assert not first.closed


@pytest.mark.parametrize("version", ["hybrid"], indirect=True)
async def test_ready_candidates(swarm):
    """
    Peers in both of a hybrid's swarms get the v2 hash first,
    and after a failed connection, the v1 hash, once they've waited out the backoff
    """
    # a port nothing listens on, so connecting to it fails at once
    with socket.socket() as closed:
        closed.bind(("127.0.0.1", 0))
        addr = Addr.parse("127.0.0.1", closed.getsockname()[1])
    v2, v1 = swarm.info_hashes
    backoff = swarm.config.swarm.backoff * 2
    swarm.picker.want([5])
    swarm.add_candidate(addr, v1)
    swarm.add_candidate(addr, v2)
    before = anyio.current_time()
    swarm._connect(before)
    assert swarm.peers[addr].info_hash == v2
    # its task hasn't started, so it's stopped already: wait for the swarm to let it go
    while addr in swarm.peers:
        await anyio.sleep(0.01)
    failed = anyio.current_time()
    assert failed - before < 1
    assert swarm._ready_candidates(failed + backoff - 1) == []
    assert swarm._ready_candidates(failed + backoff) == [(addr, v1)]


@pytest.mark.parametrize("config", [{"swarm": SwarmConfig(max_candidates=2)}], indirect=True)
@pytest.mark.limits
async def test_candidates_are_limited(new_swarm):
    """While there are max_candidates, new peers are left out"""
    addrs = [Addr.parse(f"10.0.0.{i}", 80) for i in range(1, 4)]
    for addr in addrs:
        new_swarm.add_candidate(addr, new_swarm.info_hashes[0])
    assert list(new_swarm._candidates) == addrs[:2]


@pytest.mark.parametrize("names", [{"peer.example": "10.0.0.1"}], indirect=True)
@pytest.mark.parametrize("config", [{"peers": PeerConfig(max_lookups=1)}], indirect=True)
@pytest.mark.limits
async def test_lookups_are_limited(names, new_swarm):
    """
    Host names are looked up only while there's room in the client's limit on lookups,
    and the announce waits for its lookups
    """
    response = AsyncMock(return_value=AnnounceResponse(60, [DomainAddr("peer.example", 80)]))
    with patch("btmc.protocol.swarm.announce", response):
        async with anyio.create_task_group() as tg, new_swarm.shared.lookups:
            tg.start_soon(
                new_swarm._announce, "http://tracker.example/announce", new_swarm.info_hashes[0]
            )
            await anyio.wait_all_tasks_blocked()
            # we are holding the limiter, so we should not have added a candidate
            assert new_swarm.shared.lookups.statistics().tasks_waiting == 1
            assert not new_swarm._candidates
    # after releasing the limiter, we should have added the candidate
    assert set(new_swarm._candidates) == {Addr.parse("10.0.0.1", 80)}


@pytest.mark.limits
async def test_out_of_files_to_connect(swarm, out_of_files):
    """
    A candidate we're out of file descriptors to connect to doesn't count it as a failure,
    but waits before it's tried again, since it would fail the same way
    """
    addr = Addr.parse("10.0.0.1", 1)
    swarm.picker.want([5])
    swarm.add_candidate(addr, swarm.info_hashes[0])
    swarm._connect(anyio.current_time())
    while addr in swarm.peers:
        await anyio.sleep(0.01)
    failed = anyio.current_time()
    candidate = swarm._candidates[addr]
    assert candidate.failures == 0
    assert failed - 1 < candidate.retry_at - swarm.config.swarm.retry <= failed


@pytest.mark.parametrize("config", [{"trackers": TrackerConfig(min_interval=0.05)}], indirect=True)
async def test_announces_while_anything_is_wanted(new_swarm, tracker):
    """
    Nothing is announced until something is wanted. Then we say we started,
    once nothing is wanted we say we stopped, and we start again as soon as something is.
    """
    peer_id = new_swarm.shared.peer_id
    info_hash = new_swarm.info_hashes[0]
    tracker.interval = 0
    async with anyio.create_task_group() as tg:
        tg.start_soon(new_swarm._announce_loop, tracker.urls.http, info_hash)
        await anyio.wait_all_tasks_blocked()
        assert not tracker.swarms_of(peer_id)
        new_swarm.picker.want([5])
        assert await tracker.next_event(peer_id) == (info_hash, "started")
        new_swarm.picker.found([5])
        assert await tracker.next_event(peer_id) == (info_hash, "stopped")
        new_swarm.picker.want([6])
        assert await tracker.next_event(peer_id) == (info_hash, "started")
        tg.cancel_scope.cancel()


async def test_only_trackers_that_dont_answer_are_backed_off(new_swarm, tracker):
    """
    A tracker that doesn't answer is backed off, and announced to again once that's over.
    One that refuses a torrent is up, so it isn't backed off, and we try again later.
    """
    config = new_swarm.config.trackers
    info_hash = new_swarm.info_hashes[0]
    down = "http://127.0.0.1:1/announce"
    before = anyio.current_time()
    at = await new_swarm._announce(down, info_hash)
    assert at == new_swarm.shared.tracker_ready_at(down)
    assert before + config.backoff <= at <= anyio.current_time() + config.backoff

    tracker.refuse.add(info_hash)
    before = anyio.current_time()
    at = await new_swarm._announce(tracker.urls.http, info_hash)
    assert before + config.announce_retry <= at <= anyio.current_time() + config.announce_retry
    assert new_swarm.shared.tracker_ready_at(tracker.urls.http) == 0
    assert not new_swarm.announced


@pytest.mark.parametrize(
    "config", [{"trackers": TrackerConfig(announce_timeout=0.05, backoff=0.1)}], indirect=True
)
async def test_backoff_grows_while_a_tracker_doesnt_answer(new_swarm, tracker):
    """Each announce to a tracker that doesn't answer waits twice as long as the last"""
    peer_id = new_swarm.shared.peer_id
    info_hash = new_swarm.info_hashes[0]
    tracker.unresponsive = True
    new_swarm.picker.want([5])
    announced_at = []
    async with anyio.create_task_group() as tg:
        tg.start_soon(new_swarm._announce_loop, tracker.urls.http, info_hash)
        for _ in range(4):
            assert await tracker.next_event(peer_id) == (info_hash, "started")
            announced_at.append(anyio.current_time())
        tg.cancel_scope.cancel()
    gaps = [later - earlier for earlier, later in itertools.pairwise(announced_at)]
    assert all(gap >= 0.1 * 2**i for i, gap in enumerate(gaps))


@pytest.mark.parametrize(
    ("asked", "waited"),
    [
        (7200, 7200),
        (10, 60),
        (-1, 60),
        # far past what fits in a float, so it can't be slept for as it is
        (10**400, 86400),
    ],
    ids=["asked", "too short", "negative", "too long"],
)
@pytest.mark.parametrize(
    "config", [{"trackers": TrackerConfig(min_interval=60, max_interval=86400)}], indirect=True
)
@pytest.mark.limits
async def test_trackers_interval_wins(new_swarm, tracker, asked, waited):
    """We wait as long as a tracker asks between announces, within our minimum and maximum"""
    tracker.interval = asked
    before = anyio.current_time()
    at = await new_swarm._announce(tracker.urls.http, new_swarm.info_hashes[0])
    assert before + waited <= at <= anyio.current_time() + waited


@pytest.mark.network_policy
async def test_default_blocklist(new_swarm):
    """By default, addresses that can't be peers are blocked"""
    for blocked in ["0.0.0.0", "224.0.0.1", "255.255.255.255", "::", "fe80::1", "ff02::1"]:
        new_swarm.add_candidate(Addr.parse(blocked, 80), new_swarm.info_hashes[0])
    assert not new_swarm._candidates


@pytest.mark.parametrize(
    "config", [{"client": ClientConfig(ip_blocklist=[ip_network("10.0.0.0/8")])}], indirect=True
)
@pytest.mark.network_policy
async def test_configured_blocklist(new_swarm):
    """The configured blocklist replaces the defaults"""
    new_swarm.add_candidate(Addr.parse("10.0.0.1", 80), new_swarm.info_hashes[0])
    new_swarm.add_candidate(Addr.parse("0.0.0.0", 80), new_swarm.info_hashes[0])
    assert set(new_swarm._candidates) == {Addr.parse("0.0.0.0", 80)}


@pytest.mark.parametrize(
    "config",
    [
        {"client": ClientConfig(refuse_privileged_ports=False)},
        {"client": ClientConfig(refuse_privileged_ports=True)},
    ],
    ids=["allowed", "refused"],
    indirect=True,
)
@pytest.mark.network_policy
async def test_privileged_ports(new_swarm):
    """Like libtorrent, peers at privileged ports are only refused when we're told to"""
    for port in [22, 1023, 1024]:
        new_swarm.add_candidate(Addr.parse("10.0.0.1", port), new_swarm.info_hashes[0])
    expected = {1024} if new_swarm.config.client.refuse_privileged_ports else {22, 1023, 1024}
    assert {addr.port for addr in new_swarm._candidates} == expected


@pytest.mark.parametrize(
    "names", [{"peer.example": "10.0.0.1", "blocked.example": "0.0.0.0"}], indirect=True
)
@pytest.mark.network_policy
async def test_tracker_host_names_are_looked_up(names, new_swarm):
    """Peers a tracker gives as host names become candidates if they resolve to an allowed IP"""
    peers: list[AnyAddr] = [
        Addr.parse("10.0.0.2", 80),
        DomainAddr("peer.example", 80),
        DomainAddr("blocked.example", 80),
        DomainAddr("nowhere.example", 80),
    ]
    response = AsyncMock(return_value=AnnounceResponse(60, peers))
    with patch("btmc.protocol.swarm.announce", response):
        await new_swarm._announce("http://tracker.example/announce", new_swarm.info_hashes[0])
    assert set(new_swarm._candidates) == {Addr.parse("10.0.0.2", 80), Addr.parse("10.0.0.1", 80)}


@pytest.mark.parametrize("names", [{"peer.example": "10.0.0.1"}], indirect=True)
@pytest.mark.parametrize(
    "new_swarm",
    [{"known_peers": [Addr.parse("10.0.0.2", 80), DomainAddr("peer.example", 81)]}],
    indirect=True,
)
async def test_known_host_names_are_looked_up(names, swarm):
    """Known peers become candidates when the swarm runs, for every info hash"""
    await anyio.wait_all_tasks_blocked()
    candidates = {addr: c.info_hashes for addr, c in swarm._candidates.items()}
    assert candidates == {
        Addr.parse("10.0.0.2", 80): swarm.info_hashes,
        Addr.parse("10.0.0.1", 81): swarm.info_hashes,
    }


@announcing
async def test_stop(swarm, connect, tracker):
    """
    Stopping closes every connection, then tells every tracker that knows about us that
    we stopped, even while whatever stopped it is being cancelled
    """
    peer_id = swarm.shared.peer_id
    swarm.picker.want([5])
    # from each tracker, for each info hash
    announces = 2 * len(swarm.info_hashes)
    started = {await tracker.next_event(peer_id) for _ in range(announces)}
    _, remote = await connect(1)

    # the cancel scope shield within swarm.stop should protect it from an outer cancel scope
    with anyio.CancelScope() as scope:
        scope.cancel()
        await swarm.stop()
    assert started == {(info_hash, "started") for info_hash in swarm.info_hashes}
    assert not swarm.peers
    # past whatever the peer sent before it closed
    with pytest.raises(anyio.EndOfStream):
        while True:
            await remote.receive()

    # we sent off the stop announces
    stopped = {await tracker.next_event(peer_id) for _ in range(announces)}
    assert stopped == {(info_hash, "stopped") for info_hash in swarm.info_hashes}
    assert not swarm.announced


async def test_stopped_before_running(new_swarm):
    """A swarm stopped before it runs stops as soon as it does"""
    with anyio.fail_after(1):
        await new_swarm.stop()
        await new_swarm.run()


@pytest.mark.parametrize(
    "config", [{"trackers": TrackerConfig(announces=Announces(client=1))}], indirect=True
)
@pytest.mark.limits
async def test_stopped_announces_wait_their_turn(new_swarm, tracker):
    """Saying we stopped takes a place in the limit on announces, like any other announce"""
    peer_id = new_swarm.shared.peer_id
    info_hash = new_swarm.info_hashes[0]
    async with anyio.create_task_group() as tg:
        async with new_swarm.shared.announces:
            tg.start_soon(new_swarm._announce_stopped, tracker.urls.http, info_hash)
            await anyio.wait_all_tasks_blocked()
            assert tracker.events[peer_id].empty()
        assert await tracker.next_event(peer_id) == (info_hash, "stopped")


# --- something going wrong with one disposable thing doesn't stop the swarm ---


async def test_a_failing_connection_closes_only_itself(swarm, connect, monkeypatch):
    """
    Something going wrong in one connection's task closes that connection, saying so,
    and the swarm and its other connections carry on
    """
    swarm.picker.want([5])
    broken, broken_remote = await connect(1)
    fine, _ = await connect(2)
    monkeypatch.setattr(broken, "_receive", Mock(side_effect=RuntimeError("bug")))
    await broken_remote.send(KeepAlive().encode())
    await broken.wait_state(PeerState.STOPPED)
    assert swarm.peers == {fine.addr: fine}
    assert swarm.state is SwarmState.RUNNING
    assert broken.close_reason is CloseReason.UNHANDLED_ERROR
    assert not broken.penalize


async def test_a_connection_started_as_the_swarm_stops_is_forgotten(swarm):
    """
    A connection's task runs even if the swarm stops before it starts,
    so the swarm never keeps a connection that nothing is running
    """
    addr = Addr.parse("10.0.0.1", 80)
    swarm.picker.want([5])
    swarm.add_candidate(addr, swarm.info_hashes[0])
    swarm._connect(anyio.current_time())
    assert addr in swarm.peers
    # stopping cancels the swarm before the connection's task has had a chance to start
    await swarm.stop()
    assert not swarm.peers


@announcing
async def test_a_failing_announce_doesnt_stop_the_others(failing_announces, swarm, tracker):
    """
    Something going wrong announcing to one tracker backs it off,
    and the others are still announced to
    """
    swarm.picker.want([5])
    started = {await tracker.next_event(swarm.shared.peer_id) for _ in swarm.info_hashes}
    assert swarm.shared.tracker_ready_at(tracker.urls.http) > anyio.current_time()
    assert swarm.state is SwarmState.RUNNING
    assert started == {(info_hash, "started") for info_hash in swarm.info_hashes}


async def test_a_failing_stopped_announce_doesnt_stop_the_others(
    failing_announces, new_swarm, tracker
):
    """Something going wrong telling one tracker we stopped doesn't stop the others being told"""
    info_hash = new_swarm.info_hashes[0]
    new_swarm.announced.update({(tracker.urls.http, info_hash), (tracker.urls.udp, info_hash)})
    await new_swarm.stop()
    assert await tracker.next_event(new_swarm.shared.peer_id) == (info_hash, "stopped")
    assert not new_swarm.announced


@pytest.mark.parametrize(
    "names", [{"good.example": "10.0.0.1", "bad.example": RuntimeError("bug")}], indirect=True
)
@pytest.mark.parametrize(
    "new_swarm",
    [{"known_peers": [DomainAddr("bad.example", 80), DomainAddr("good.example", 80)]}],
    indirect=True,
)
async def test_a_failing_lookup_drops_only_that_name(names, swarm):
    """Something going wrong looking up one host name drops it, and the others are looked up"""
    await anyio.wait_all_tasks_blocked()
    assert set(swarm._candidates) == {Addr.parse("10.0.0.1", 80)}
    assert swarm.state is SwarmState.RUNNING
