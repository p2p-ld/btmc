import logging
from unittest.mock import Mock

import anyio
import pytest

from btmc import Peer
from btmc.config import Connections, PeerConfig
from btmc.exceptions import ConnectedToOurselves, MalformedMessage, PeerError
from btmc.protocol.events import Event
from btmc.protocol.messages import (
    Bitfield,
    BitfieldMessage,
    Choke,
    Handshake,
    Have,
    Interested,
    KeepAlive,
    NotInterested,
    PeerMessage,
    Piece,
    Request,
    Unchoke,
    Unknown,
)
from btmc.protocol.peer import CloseReason, PeerState
from btmc.types import Block

from ..fixtures import ADDR, INFO_HASH, OUR_ID, THEIR_ID

OUR_HANDSHAKE = Handshake(INFO_HASH, OUR_ID).encode()
THEIR_HANDSHAKE = Handshake(INFO_HASH, THEIR_ID).encode()

incoming = pytest.mark.parametrize("new_peer", ["incoming"], indirect=True)
"""For a peer that connected to us"""


async def test_run(peer, remote, caplog):
    """
    What arrives is handed over, what's sent goes out after our handshake,
    the connection holds a place in the connection limit,
    and the remote end closing ends the connection
    """
    caplog.set_level(logging.DEBUG, logger="btmc.protocol.peer")
    received: list[PeerMessage] = []
    peer.add_callback(Event.MESSAGE, lambda _, msg: received.append(msg))
    # handshaking
    assert await remote.receive_exactly(Handshake.LENGTH) == OUR_HANDSHAKE
    assert peer.shared.connections.borrowed_tokens == 1
    await remote.send(THEIR_HANDSHAKE + Unchoke().encode())
    await anyio.wait_all_tasks_blocked()

    # unchoking
    assert received == [Unchoke()]
    peer.send(Interested())
    interested = Interested().encode()
    assert await remote.receive_exactly(len(interested)) == interested

    # disconnect
    await remote.send_eof()
    await peer.wait_state(PeerState.STOPPED)
    assert peer.close_reason is CloseReason.CONNECTION_LOST
    # connections ending is ordinary, so it's only logged for debugging
    assert any(
        r.levelno == logging.DEBUG and any(isinstance(a, anyio.IncompleteRead) for a in r.args)
        for r in caplog.records
    )
    assert peer.shared.connections.borrowed_tokens == 0


async def test_split_anywhere(peer, remote):
    """Bytes arrive in whatever chunks the network gives us"""
    received: list[PeerMessage] = []
    peer.add_callback(Event.MESSAGE, lambda _, msg: received.append(msg))
    bits = BitfieldMessage(Bitfield(16, b"\xa0\x40"))
    data = THEIR_HANDSHAKE + bits.encode() + Unchoke().encode()
    for i in range(0, len(data), 7):
        await remote.send(data[i : i + 7])
    await anyio.wait_all_tasks_blocked()
    assert received == [bits, Unchoke()]
    assert peer.remote_peer_id == THEIR_ID
    assert list(peer.has) == [0, 2, 9]
    assert not peer.choked


async def test_close(peer, remote):
    """Closing the peer from outside ends the connection and closes the stream"""
    await remote.receive_exactly(Handshake.LENGTH)
    peer.close(CloseReason.IDLE)
    await peer.wait_state(PeerState.STOPPED)
    assert peer.close_reason is CloseReason.IDLE
    with pytest.raises(anyio.EndOfStream):
        await remote.receive()


@pytest.mark.parametrize(
    "config", [{"peers": PeerConfig(connections=Connections(client=1))}], indirect=True
)
async def test_close_while_waiting_for_a_place(new_peer):
    """Closing a peer stops it running, even while it's waiting for a place in the limit"""
    async with new_peer.shared.connections, anyio.create_task_group() as tg:
        tg.start_soon(new_peer.run)
        await anyio.wait_all_tasks_blocked()
        assert new_peer.shared.connections.statistics().tasks_waiting == 1
        new_peer.close(CloseReason.IDLE)
    assert new_peer.close_reason is CloseReason.IDLE


@pytest.mark.parametrize("new_peer", ["unconnected"], indirect=True)
@pytest.mark.limits
async def test_out_of_files_to_connect(new_peer, out_of_files):
    """Running out of file descriptors to connect with isn't held against the peer"""
    await new_peer.run()
    assert new_peer.close_reason is CloseReason.OUT_OF_RESOURCES
    assert not new_peer.close_reason.failed


@pytest.mark.parametrize(
    "config", [{"peers": PeerConfig(connections=Connections(client=1))}], indirect=True
)
async def test_closed_before_running(new_peer):
    """
    A peer closed before it runs is stopping until it does,
    and then doesn't wait for a place in the connection limit
    """
    new_peer.close(CloseReason.STOPPING)
    assert new_peer.state is PeerState.STOPPING
    async with new_peer.shared.connections:
        with anyio.fail_after(1):
            await new_peer.run()
    assert new_peer.state is PeerState.STOPPED


@pytest.mark.parametrize(
    "data",
    [
        Handshake(bytes(20), THEIR_ID).encode(),
        b"\x13BitTorrent protocox" + THEIR_HANDSHAKE[20:],
    ],
    ids=["other info hash", "not bittorrent"],
)
@pytest.mark.validation
async def test_protocol_error_ends_run(new_peer, remote, data, caplog):
    caplog.set_level(logging.DEBUG, logger="btmc.protocol.peer")
    await remote.send(data)
    await new_peer.run()
    assert new_peer.close_reason is CloseReason.PROTOCOL_ERROR
    assert any(isinstance(r.exc_info[1], PeerError) for r in caplog.records if r.exc_info)


@pytest.mark.validation
async def test_connected_to_ourselves(new_peer, remote):
    """A handshake with our own peer id closes the connection, since it's to ourselves"""
    await remote.send(Handshake(INFO_HASH, OUR_ID).encode())
    await new_peer.run()
    assert new_peer.close_reason is CloseReason.OURSELVES


@pytest.mark.parametrize(
    "data",
    [
        (2).to_bytes(4) + b"\x00\x00",
        (4).to_bytes(4) + b"\x04\x00\x00\x00",
        # 10 pieces take 2 bytes
        (2).to_bytes(4) + b"\x05\x80",
        (4).to_bytes(4) + b"\x05\x80\x00\x00",
        # only the start of these is sent, since the rest is never read
        (1 + 8 + 16384 + 1).to_bytes(4) + b"\x07",
        b"\x7f\xff\xff\xff\x00",
    ],
    ids=[
        "choke with a body",
        "short have",
        "short bitfield",
        "long bitfield",
        "piece longer than a block",
        "huge choke",
    ],
)
@pytest.mark.validation
async def test_malformed_message_ends_run(new_peer, remote, data, caplog):
    """A message of the wrong length for its kind closes the connection before its body is read"""
    caplog.set_level(logging.DEBUG, logger="btmc.protocol.peer")
    await remote.send(THEIR_HANDSHAKE + data)
    await new_peer.run()
    assert new_peer.close_reason is CloseReason.MALFORMED_MESSAGE
    assert any(isinstance(r.exc_info[1], MalformedMessage) for r in caplog.records if r.exc_info)


@pytest.mark.limits
async def test_unknown_messages_are_skipped(peer, remote):
    """
    Messages of extensions we don't speak are skipped however long they are,
    and don't count as the peer being alive
    """
    received: list[PeerMessage] = []
    peer.add_callback(Event.MESSAGE, lambda _, msg: received.append(msg))
    await remote.send(THEIR_HANDSHAKE)
    await peer.wait_state(PeerState.CONNECTED)
    handshaken_at = peer.received_at
    await anyio.sleep(0.01)
    await remote.send(Unknown(20, bytes(100_000)).encode())
    await anyio.wait_all_tasks_blocked()
    assert peer.received_at == handshaken_at
    await remote.send(Unchoke().encode())
    await anyio.wait_all_tasks_blocked()
    assert received == [Unchoke()]


@pytest.mark.parametrize(
    "config", [{"peers": PeerConfig(max_unknown_message_size=10)}], indirect=True
)
@incoming
@pytest.mark.limits
async def test_long_unknown_message(peer, remote):
    """An unknown message too long to skip closes the peer before its body is read"""
    await remote.send(Unknown(20, bytes(10)).encode())
    await anyio.wait_all_tasks_blocked()
    assert peer.state is PeerState.CONNECTED
    await remote.send((2**30).to_bytes(4) + bytes([20]))
    await peer.wait_state(PeerState.STOPPED)
    assert peer.close_reason is CloseReason.PROTOCOL_ERROR


@incoming
async def test_incoming(peer, remote):
    """A peer that connected to us has sent its handshake already, so messages come next"""
    received: list[PeerMessage] = []
    peer.add_callback(Event.MESSAGE, lambda _, msg: received.append(msg))
    assert peer.remote_peer_id == THEIR_ID
    assert await remote.receive_exactly(Handshake.LENGTH) == OUR_HANDSHAKE
    await remote.send(Unchoke().encode())
    await anyio.wait_all_tasks_blocked()
    assert received == [Unchoke()]


async def test_state(new_peer, remote):
    """
    A peer is stopped until it runs, connecting until both handshakes are done,
    and connected until it closes, and its callbacks hear about each state it enters
    """
    entered: list[PeerState] = []
    for state in PeerState:
        new_peer.add_callback(state, lambda p: entered.append(p.state))
    assert new_peer.state is PeerState.STOPPED
    async with anyio.create_task_group() as tg:
        tg.start_soon(new_peer.run)
        await remote.receive_exactly(Handshake.LENGTH)
        assert new_peer.state is PeerState.CONNECTING
        await remote.send(THEIR_HANDSHAKE)
        await new_peer.wait_state(PeerState.CONNECTED)
        new_peer.close(CloseReason.STOPPING)
    assert entered == [
        PeerState.CONNECTING,
        PeerState.CONNECTED,
        PeerState.STOPPING,
        PeerState.STOPPED,
    ]


@incoming
async def test_stopped_says_why(peer, remote):
    """By the time a peer has stopped, it knows why"""
    reasons: list[CloseReason | None] = []
    peer.add_callback(PeerState.STOPPED, lambda p: reasons.append(p.close_reason))
    await remote.send_eof()
    await peer.wait_state(PeerState.STOPPED)
    assert reasons == [CloseReason.CONNECTION_LOST]


@pytest.mark.parametrize("reason", list(CloseReason))
def test_what_counts_as_a_failure(reason):
    """Like libtorrent, only not being able to connect, and breaking the protocol, are failures"""
    failures = {
        CloseReason.CONNECT_FAILED,
        CloseReason.PROTOCOL_ERROR,
        CloseReason.MALFORMED_MESSAGE,
        CloseReason.WASTED_DATA,
        CloseReason.TOO_MANY_REQUESTS,
    }
    assert reason.failed is (reason in failures)


async def test_not_connected_without_a_handshake(new_peer, remote):
    """A peer whose handshake is wrong stops without having connected"""
    connected = Mock()
    new_peer.add_callback(PeerState.CONNECTED, connected)
    await remote.send(Handshake(bytes(20), THEIR_ID).encode())
    await new_peer.run()
    connected.assert_not_called()
    assert new_peer.connected_at is None


@pytest.mark.validation
def test_incoming_from_ourselves(pipe, shared):
    connection, _ = pipe
    with pytest.raises(ConnectedToOurselves):
        Peer.from_incoming(ADDR, Handshake(INFO_HASH, OUR_ID), 10, shared, 0, connection)


@pytest.mark.parametrize("config", [{"peers": PeerConfig(keepalive_interval=0.01)}], indirect=True)
async def test_keepalive(peer, remote):
    """Keepalives are sent when there's been nothing else to send for a while"""
    await remote.receive_exactly(Handshake.LENGTH)
    assert await remote.receive_exactly(4) == KeepAlive().encode()


@pytest.mark.parametrize(
    "config",
    [{"peers": PeerConfig(connect_timeout=0, handshake_timeout=0.05, timeout_check_interval=0.01)}],
    indirect=True,
)
@pytest.mark.limits
async def test_times_out_on_its_own(new_peer):
    """A running peer closes itself when the peer goes quiet for too long"""
    await new_peer.run()
    assert new_peer.close_reason is CloseReason.NO_HANDSHAKE


async def test_sending(peer, remote):
    """Our handshake goes first, then what we send, in the order it was sent, in one write"""
    assert await remote.receive_exactly(Handshake.LENGTH) == OUR_HANDSHAKE
    peer.send(Interested())
    peer.send(Request(1, 0, 3))
    assert peer.interested
    assert peer.requests == {Block(1, 0, 3)}
    assert await remote.receive() == Interested().encode() + Request(1, 0, 3).encode()


async def test_cant_send_before_running(new_peer):
    """A peer has nowhere to queue messages until it runs"""
    with pytest.raises(RuntimeError):
        new_peer.send(Interested())
    assert not new_peer.interested


async def test_interest_is_only_sent_when_it_changes(peer, remote, clock):
    """Interest is sent only when it changes, and when it does, the peer records when"""
    assert await remote.receive_exactly(Handshake.LENGTH) == OUR_HANDSHAKE
    steps = [(True, True), (True, False), (False, True), (False, False), (True, True)]
    for interested, changes in steps:
        before = peer.interest_changed_at
        clock.now += 1
        peer.set_interested(interested)
        assert (peer.interest_changed_at == clock.now) is changes
        assert (peer.interest_changed_at == before) is not changes
    interest = Interested().encode() + NotInterested().encode() + Interested().encode()
    assert await remote.receive() == interest


async def test_nothing_sent_after_closing(peer, remote):
    await remote.receive_exactly(Handshake.LENGTH)
    peer.close(CloseReason.IDLE)
    peer.send(Interested())
    with pytest.raises(anyio.EndOfStream):
        await remote.receive()


@incoming
async def test_choking(new_peer):
    assert new_peer.choked
    new_peer._receive(Unchoke(), 0)
    assert not new_peer.choked
    new_peer._receive(Choke(), 0)
    assert new_peer.choked


@incoming
async def test_have(new_peer):
    """Repeated haves change nothing, so they aren't returned"""
    assert new_peer._receive(Have(3), 0) == Have(3)
    assert new_peer._receive(Have(3), 0) is None
    assert list(new_peer.has) == [3]
    with pytest.raises(PeerError):
        new_peer._receive(Have(10), 0)


@incoming
async def test_later_bitfield_replaces_what_the_peer_has(new_peer):
    new_peer._receive(Have(3), 0)
    bits = BitfieldMessage(Bitfield(16, b"\x80\x00"))
    assert new_peer._receive(bits, 0) == bits
    assert list(new_peer.has) == [0]


@incoming
@pytest.mark.validation
async def test_requests(peer, remote):
    """
    Blocks we asked for are handed over once, and anything else is dropped,
    including blocks of a different length from what we asked for
    """
    received: list[PeerMessage] = []
    peer.add_callback(Event.MESSAGE, lambda _, msg: received.append(msg))
    peer.send(Request(1, 0, 3))
    peer.send(Request(1, 16384, 3))
    for piece in (
        Piece(1, 0, b"abc"),
        Piece(1, 0, b"abc"),
        Piece(2, 0, b"x"),
        Piece(1, 16384, b"ab"),
    ):
        await remote.send(piece.encode())
    await anyio.wait_all_tasks_blocked()
    assert received == [Piece(1, 0, b"abc")]
    assert peer.received == 3
    assert peer.requests == {Block(1, 16384, 3)}


@pytest.mark.parametrize(
    "config",
    [{"peers": PeerConfig(max_wasted_bytes=10, max_unknown_message_size=10)}],
    indirect=True,
)
@pytest.mark.parametrize(
    "waste",
    [Piece(2, 0, b"x" * 6), Unknown(20, bytes(6))],
    ids=["block we didn't ask for", "unknown message"],
)
@incoming
@pytest.mark.limits
async def test_wasted_data(peer, remote, waste):
    """
    Blocks we didn't ask for, and messages of extensions we don't speak,
    close the connection once they're more than max_wasted_bytes
    """
    await remote.send(waste.encode())
    await anyio.wait_all_tasks_blocked()
    assert peer.state is PeerState.CONNECTED
    await remote.send(waste.encode())
    await peer.wait_state(PeerState.STOPPED)
    assert peer.close_reason is CloseReason.WASTED_DATA


@pytest.mark.parametrize("config", [{"peers": PeerConfig(max_requests=2)}], indirect=True)
@incoming
@pytest.mark.limits
async def test_too_many_requests(peer, remote):
    """We never unchoke, so a peer sending more than max_requests requests is closed"""
    for _ in range(2):
        await remote.send(Request(1, 0, 16384).encode())
    await anyio.wait_all_tasks_blocked()
    assert peer.state is PeerState.CONNECTED
    await remote.send(Request(1, 0, 16384).encode())
    await peer.wait_state(PeerState.STOPPED)
    assert peer.close_reason is CloseReason.TOO_MANY_REQUESTS


@incoming
async def test_choke_forgets_requests(peer, remote):
    """
    A peer throws away our requests when it chokes us, so it forgets them,
    once the message callbacks have found them on the peer
    """
    seen: list[tuple[PeerMessage, list[Block]]] = []
    peer.add_callback(Event.MESSAGE, lambda p, msg: seen.append((msg, sorted(p.requests))))
    await remote.send(Unchoke().encode())
    await anyio.wait_all_tasks_blocked()
    peer.send(Request(2, 0, 3))
    peer.send(Request(1, 0, 3))
    await remote.send(Choke().encode())
    await anyio.wait_all_tasks_blocked()
    assert seen[-1] == (Choke(), [Block(1, 0, 3), Block(2, 0, 3)])
    assert peer.requests == set()


# ---- timeouts ----


@pytest.mark.limits
async def test_no_handshake(new_peer):
    timeouts = new_peer.config.peers
    limit = new_peer.received_at + timeouts.connect_timeout + timeouts.handshake_timeout
    # a second inside the limit, since the clock's times don't add up exactly
    new_peer._check_timeouts(limit - 1)
    assert new_peer.state is PeerState.STOPPED
    new_peer._check_timeouts(limit + 1)
    assert new_peer.close_reason is CloseReason.NO_HANDSHAKE


@pytest.mark.parametrize(
    "config", [{"peers": PeerConfig(connections=Connections(client=1))}], indirect=True
)
@pytest.mark.limits
async def test_no_handshake_counts_from_getting_a_place(clock, new_peer):
    """
    However long a peer waits for a place in the connection limit,
    it has the whole time to connect and handshake once it has one
    """
    timeouts = new_peer.config.peers
    allowed = timeouts.connect_timeout + timeouts.handshake_timeout
    async with anyio.create_task_group() as tg:
        async with new_peer.shared.connections:
            tg.start_soon(new_peer.run)
            await anyio.wait_all_tasks_blocked()
            assert new_peer.state is PeerState.CONNECTING
            clock.now += 2 * allowed
        await anyio.wait_all_tasks_blocked()
        # a second inside the limit, since the clock's times don't add up exactly
        new_peer._check_timeouts(clock.now + allowed - 1)
        assert new_peer.state is PeerState.CONNECTING
        new_peer._check_timeouts(clock.now + allowed + 1)
        assert new_peer.close_reason is CloseReason.NO_HANDSHAKE


@incoming
@pytest.mark.limits
async def test_requests_time_out(peer):
    """Pending requests time out when no block arrives, even if the peer sends other things"""
    start = peer.received_at
    timeout = peer.config.peers.request_timeout
    peer._check_timeouts(start)
    peer.send(Request(1, 0, 3))
    # a second inside the limit, since the clock's times don't add up exactly
    peer._receive(Have(2), start + timeout - 1)
    peer._check_timeouts(start + timeout - 1)
    assert peer.state is PeerState.CONNECTED
    peer._check_timeouts(start + timeout + 1)
    assert peer.close_reason is CloseReason.REQUESTS_TIMED_OUT


@incoming
@pytest.mark.limits
async def test_idle(new_peer):
    limit = new_peer.received_at + new_peer.config.peers.idle_timeout
    new_peer._check_timeouts(limit - 1)
    assert new_peer.state is PeerState.STOPPED
    new_peer._check_timeouts(limit + 1)
    assert new_peer.close_reason is CloseReason.IDLE
