"""Which peers a torrent knows of, and which it connects to next"""

import itertools
import math
from ipaddress import ip_network
from unittest.mock import Mock

import anyio
import pytest
from torrent_models.types.v2 import BLOCK_SIZE as B

from btmc.config import ClientConfig, Connections, PeerConfig, SwarmConfig
from btmc.protocol.events import Event
from btmc.protocol.peer import CloseReason
from btmc.protocol.peer_picker import (
    BAN_TRUST,
    MAX_TRUST,
    PeerSource,
    SmartBan,
    _PeerRecord,
    _RankedList,
)
from btmc.protocol.shared import BanReason
from btmc.protocol.torrent import ReceivedPiece
from btmc.types import Addr

PUBLIC = Addr.parse("8.8.8.8", 80)
OTHER_PUBLIC = Addr.parse("1.1.1.1", 80)
PRIVATE = Addr.parse("10.0.0.1", 80)


async def test_best_peers_first(peer_picker):
    """
    Of peers never connected to, ones on a private network go first,
    then ones from the best source. As many are picked as asked for,
    and connected peers aren't picked.
    """
    info_hash = peer_picker.info_hashes[0]
    peer_picker.found([PUBLIC], info_hash, PeerSource.TRACKER)
    peer_picker.found([PRIVATE], info_hash, PeerSource.TRACKER)
    peer_picker.found([OTHER_PUBLIC], info_hash, PeerSource.KNOWN)
    now = anyio.current_time()
    best = [(PRIVATE, info_hash), (OTHER_PUBLIC, info_hash), (PUBLIC, info_hash)]
    assert peer_picker.pick(now, (), math.inf) == best
    assert peer_picker.pick(now, (), 2) == best[:2]
    assert peer_picker.pick(now, [PRIVATE], 2) == best[1:]
    assert not peer_picker.pick(now, [PRIVATE, OTHER_PUBLIC, PUBLIC], math.inf)


@pytest.mark.parametrize("config", [{"swarm": SwarmConfig(retry=100, backoff=10)}], indirect=True)
async def test_fewest_failures_first(peer_picker, make_peer):
    """A peer that failed goes after ones that haven't, even ones we connected to since"""
    info_hash = peer_picker.info_hashes[0]
    peer_picker.found([PRIVATE, PUBLIC], info_hash, PeerSource.TRACKER)
    # on a private network, and waiting 20 seconds rather than 100,
    # so only having failed puts it last
    peer_picker.ended(make_peer(PRIVATE, CloseReason.CONNECT_FAILED))
    peer_picker.ended(make_peer(PUBLIC, CloseReason.IDLE, connected=True))
    later = anyio.current_time() + 3600
    assert [c.addr for c in peer_picker.pick(later, (), math.inf)] == [PUBLIC, PRIVATE]


@pytest.mark.parametrize("config", [{"swarm": SwarmConfig(retry=100, backoff=10)}], indirect=True)
async def test_failed_peers_go_while_better_ones_wait(peer_picker, make_peer):
    """A peer that failed is picked while every peer that failed less is still waiting"""
    info_hash = peer_picker.info_hashes[0]
    peer_picker.found([PRIVATE, PUBLIC], info_hash, PeerSource.TRACKER)
    # waits 100 seconds
    peer_picker.ended(make_peer(PRIVATE, CloseReason.IDLE, connected=True))
    # waits 20 seconds
    peer_picker.ended(make_peer(PUBLIC, CloseReason.CONNECT_FAILED))
    picked = peer_picker.pick(anyio.current_time() + 50, (), math.inf)
    assert [c.addr for c in picked] == [PUBLIC]


async def test_waiting_after_a_connection(peer_picker, make_peer):
    """
    After a connection that didn't fail, a peer waits :attr:`.SwarmConfig.retry`,
    and once its wait is over it's ready again
    """
    retry = peer_picker.config.swarm.retry
    peer_picker.found([PUBLIC], peer_picker.info_hashes[0], PeerSource.TRACKER)
    peer_picker.ended(make_peer(PUBLIC, CloseReason.IDLE, connected=True))
    assert not peer_picker.pick(anyio.current_time() + retry - 1, (), 1)
    assert [c.addr for c in peer_picker.pick(anyio.current_time() + retry, (), 1)] == [PUBLIC]


async def test_turned_over_peers_wait_behind_untried_peers(peer_picker, make_peer, clock):
    """
    A peer dropped for a better one waits :attr:`.SwarmConfig.retry` like any connection
    that didn't fail, and after that, peers we've never tried go first, even worse ones
    """
    retry = peer_picker.config.swarm.retry
    # on a private network, so it would go first if it hadn't been tried
    dropped, untried = PRIVATE, PUBLIC
    peer_picker.found([dropped, untried], peer_picker.info_hashes[0], PeerSource.TRACKER)
    peer_picker.ended(make_peer(dropped, CloseReason.TURNOVER, connected=True))
    assert [c.addr for c in peer_picker.pick(clock.now + retry - 1, (), math.inf)] == [untried]
    picked = peer_picker.pick(clock.now + retry, (), math.inf)
    assert [c.addr for c in picked] == [untried, dropped]


async def test_failures_back_off_until_given_up(peer_picker, make_peer):
    """
    A peer waits twice as long after each failure in a row,
    and is given up on after :attr:`.SwarmConfig.max_failures`
    """
    swarm = peer_picker.config.swarm
    peer_picker.found([PUBLIC], peer_picker.info_hashes[0], PeerSource.TRACKER)
    now = anyio.current_time()
    for failures in range(1, swarm.max_failures):
        assert [c.addr for c in peer_picker.pick(now, (), 1)] == [PUBLIC]
        peer_picker.ended(make_peer(PUBLIC, CloseReason.CONNECT_FAILED))
        wait = swarm.backoff * 2**failures
        now = anyio.current_time()
        assert not peer_picker.pick(now + wait - 1, (), 1)
        now += wait
    assert [c.addr for c in peer_picker.pick(now, (), 1)] == [PUBLIC]
    peer_picker.ended(make_peer(PUBLIC, CloseReason.CONNECT_FAILED))
    assert peer_picker._records[PUBLIC].failures == swarm.max_failures
    assert not peer_picker.pick(anyio.current_time() + 10**9, (), 1)


async def test_connecting_forgives_failures(peer_picker, make_peer):
    """Like libtorrent, a connection that's made forgives a peer's failures"""
    peer_picker.found([PUBLIC], peer_picker.info_hashes[0], PeerSource.TRACKER)
    peer_picker.ended(make_peer(PUBLIC, CloseReason.CONNECT_FAILED))
    peer_picker.connected(make_peer(PUBLIC, CloseReason.IDLE, connected=True))
    assert peer_picker._records[PUBLIC].failures == 0


@pytest.mark.parametrize("config", [{"swarm": SwarmConfig(max_failures=1)}], indirect=True)
async def test_given_up_for_good(peer_picker, make_peer):
    """A peer we gave up on is never tried again, however often we hear of it"""
    info_hash = peer_picker.info_hashes[0]
    peer_picker.found([PUBLIC], info_hash, PeerSource.TRACKER)
    peer_picker.ended(make_peer(PUBLIC, CloseReason.CONNECT_FAILED))
    for source in (PeerSource.TRACKER, PeerSource.KNOWN):
        peer_picker.found([PUBLIC], info_hash, source)
    assert peer_picker._records[PUBLIC].failures == 1
    assert not peer_picker.pick(anyio.current_time() + 10**9, (), 1)


async def test_hearing_of_a_peer_again(peer_picker):
    """Hearing of a peer we know from a better source moves it up"""
    info_hash = peer_picker.info_hashes[0]
    peer_picker.found([PUBLIC, OTHER_PUBLIC], info_hash, PeerSource.TRACKER)
    records = peer_picker._records
    # a tie goes to PUBLIC, so only the better source can move OTHER_PUBLIC up
    records[PUBLIC].tiebreak, records[OTHER_PUBLIC].tiebreak = 1.0, 0.0
    for record in records.values():
        peer_picker._ranked.resort(record)
    now = anyio.current_time()
    assert [c.addr for c in peer_picker.pick(now, (), math.inf)] == [PUBLIC, OTHER_PUBLIC]
    peer_picker.found([OTHER_PUBLIC], info_hash, PeerSource.KNOWN)
    assert records[OTHER_PUBLIC].sources == PeerSource.TRACKER | PeerSource.KNOWN
    assert [c.addr for c in peer_picker.pick(now, (), math.inf)] == [OTHER_PUBLIC, PUBLIC]


async def test_peers_that_connected_to_us(peer_picker, make_peer):
    """
    A peer that connected to us is known while it's connected, and forgotten after,
    since it connected from a port we can't connect back to. One we knew already stays known.
    """
    info_hash = peer_picker.info_hashes[0]
    peer_picker.found([PUBLIC], info_hash, PeerSource.TRACKER)
    for addr in (PUBLIC, PRIVATE):
        assert peer_picker.accept(addr, info_hash, ())
        assert addr in peer_picker._records
        peer_picker.ended(make_peer(addr, CloseReason.IDLE, connected=True))
    assert set(peer_picker._records) == {PUBLIC}


@pytest.mark.bans
async def test_accepting_connections(peer_picker):
    """A connection a peer made to us isn't taken if we're connected to it already, or banned it"""
    info_hash = peer_picker.info_hashes[0]
    assert not peer_picker.accept(PUBLIC, info_hash, [PUBLIC])
    peer_picker.shared.ban(PRIVATE, BanReason.BAD_DATA)
    assert not peer_picker.accept(PRIVATE, info_hash, ())


@pytest.mark.parametrize(
    "config", [{"peers": PeerConfig(connections=Connections(ip=1))}], indirect=True
)
@pytest.mark.limits
async def test_connections_per_ip(peer_picker):
    """
    Only so many connections go to one IP address, whatever their ports, whichever side
    starts them, counting the peers picked together
    """
    info_hash = peer_picker.info_hashes[0]
    connected = [Addr.parse("10.0.0.1", 1)]
    same_ip = Addr.parse("10.0.0.1", 2)
    assert not peer_picker.accept(same_ip, info_hash, connected)
    assert peer_picker.accept(Addr.parse("10.0.0.2", 2), info_hash, connected)
    peer_picker.found([same_ip, Addr.parse("10.0.0.1", 3)], info_hash, PeerSource.TRACKER)
    now = anyio.current_time()
    assert not peer_picker.pick(now, connected, math.inf)
    [picked] = peer_picker.pick(now, (), math.inf)
    assert picked.addr.ip == same_ip.ip


@pytest.mark.bans
async def test_banned_peers_are_forgotten(peer_picker):
    """A peer that's banned is forgotten, and not found again"""
    peer_picker.found([PUBLIC], peer_picker.info_hashes[0], PeerSource.TRACKER)
    peer_picker.shared.ban(PUBLIC, BanReason.BAD_DATA)
    assert not peer_picker._records
    peer_picker.found([PUBLIC], peer_picker.info_hashes[0], PeerSource.TRACKER)
    assert not peer_picker._records


@pytest.mark.bans
async def test_banned_while_connected(peer_picker, make_peer, caplog):
    """
    A peer banned while we're connected to it is forgotten straight away,
    and its connection ending without a record isn't a bug
    """
    peer_picker.found([PUBLIC], peer_picker.info_hashes[0], PeerSource.TRACKER)
    peer_picker.connected(make_peer(PUBLIC, connected=True))
    peer_picker.shared.ban(PUBLIC, BanReason.BAD_DATA)
    assert PUBLIC not in peer_picker._records
    peer_picker.ended(make_peer(PUBLIC, CloseReason.BANNED, connected=True))
    assert "has no record" not in caplog.text


async def test_missing_record_is_a_bug(peer_picker, make_peer, caplog):
    """A connection ending to a peer we never knew of, and didn't ban, is logged as a bug"""
    peer_picker.ended(make_peer(PUBLIC, CloseReason.IDLE, connected=True))
    assert "has no record" in caplog.text


@pytest.mark.bans
async def test_breaking_the_protocol_gets_a_ban(peer_picker, make_peer):
    """
    A peer whose connection closed for something no working client does is banned,
    which comes back to the peer picker through the shared bans, and it forgets it
    """
    peer_picker.found([PUBLIC], peer_picker.info_hashes[0], PeerSource.TRACKER)
    bans = Mock()
    peer_picker.add_callback(Event.BAN, bans)
    peer_picker.ended(make_peer(PUBLIC, CloseReason.MALFORMED_MESSAGE, connected=True))
    bans.assert_called_once_with(PUBLIC, BanReason.MALFORMED_MESSAGE)
    assert peer_picker.shared.is_banned(PUBLIC)
    assert PUBLIC not in peer_picker._records


ONE_CONNECTION = PeerConfig(connections=Connections(torrent=1))
"""Room for only one connection, so there can be as few as two peers known"""


@pytest.mark.parametrize(
    "config", [{"swarm": SwarmConfig(max_candidates=2), "peers": ONE_CONNECTION}], indirect=True
)
@pytest.mark.limits
async def test_peers_are_limited(peer_picker, make_peer):
    """
    While there are max_candidates peers, a new peer takes the place of one that has failed,
    and is left out if none has
    """
    info_hash = peer_picker.info_hashes[0]
    peer_picker.found([PUBLIC, PRIVATE], info_hash, PeerSource.TRACKER)
    peer_picker.found([OTHER_PUBLIC], info_hash, PeerSource.TRACKER)
    assert set(peer_picker._records) == {PUBLIC, PRIVATE}

    peer_picker.ended(make_peer(PRIVATE, CloseReason.CONNECT_FAILED))
    peer_picker.found([OTHER_PUBLIC], info_hash, PeerSource.TRACKER)
    assert set(peer_picker._records) == {PUBLIC, OTHER_PUBLIC}


@pytest.mark.parametrize(
    "config",
    [{"swarm": SwarmConfig(max_candidates=2, max_failures=1), "peers": ONE_CONNECTION}],
    indirect=True,
)
@pytest.mark.limits
async def test_given_up_peers_make_room(peer_picker, make_peer):
    """A peer we gave up on makes room for a new one"""
    info_hash = peer_picker.info_hashes[0]
    peer_picker.found([PUBLIC, OTHER_PUBLIC], info_hash, PeerSource.TRACKER)
    peer_picker.ended(make_peer(PUBLIC, CloseReason.CONNECT_FAILED))
    peer_picker.found([PRIVATE], info_hash, PeerSource.TRACKER)
    assert set(peer_picker._records) == {OTHER_PUBLIC, PRIVATE}


@pytest.mark.parametrize(
    "config",
    [
        {
            "swarm": SwarmConfig(max_candidates=5, max_failures=2, backoff=10),
            "peers": PeerConfig(connections=Connections(torrent=4)),
        }
    ],
    indirect=True,
)
@pytest.mark.limits
async def test_connected_peers_never_make_room(peer_picker, make_peer, clock):
    """
    While it's full, a peer we're connected to, or connecting to, is never forgotten to make
    room for a new one, so every connection has a record until it ends. That holds because
    peers that make room have to be given up on, or have failed and be waiting, and:

    - we only connect to peers whose wait is over, that we haven't given up on
    - a peer connecting to us has its failures forgiven
    """
    info_hash = peer_picker.info_hashes[0]
    retrying, given_up, waiting, untried = PUBLIC, OTHER_PUBLIC, PRIVATE, Addr.parse("9.9.9.9", 80)
    peer_picker.found([retrying, given_up, waiting, untried], info_hash, PeerSource.TRACKER)
    # waits 20 seconds after failing once
    peer_picker.ended(make_peer(retrying, CloseReason.CONNECT_FAILED))
    for _ in range(2):
        peer_picker.ended(make_peer(given_up, CloseReason.CONNECT_FAILED))
    clock.now += 15
    peer_picker.ended(make_peer(waiting, CloseReason.CONNECT_FAILED))
    clock.now += 5

    connecting = peer_picker.pick(clock.now, (), 3)
    assert [candidate.addr for candidate in connecting] == [untried, retrying]
    connected = [candidate.addr for candidate in connecting]
    assert peer_picker.accept(given_up, info_hash, connected)
    connected.append(given_up)

    new = [Addr.parse(f"10.0.0.{i}", 80) for i in range(2, 5)]
    peer_picker.found(new, info_hash, PeerSource.TRACKER)
    # one fits, the waiting peer makes room for another, and then nothing can
    assert set(peer_picker._records) == {*connected, *new[:2]}


async def test_rate_decays(peer_picker, make_peer, clock):
    """
    A peer's rate follows how fast it sends us blocks, and halves every half life
    once it stops, so a peer that slows down soon ranks lower
    """
    half_life = peer_picker.config.swarm.turnover_rate_half_life
    peer_picker.found([PUBLIC], peer_picker.info_hashes[0], PeerSource.TRACKER)
    peer = make_peer(PUBLIC, connected=True)
    peer_picker.connected(peer)
    record = peer_picker._records[PUBLIC]
    # a thousand bytes a second, for one half life
    peer.received = 1000 * half_life
    clock.now += half_life
    peer_picker.update_peers(clock.now, [peer])
    assert record.receive_rate == pytest.approx(500)
    clock.now += half_life
    peer_picker.update_peers(clock.now, [peer])
    assert record.receive_rate == pytest.approx(250)


async def test_connected_peers_rank_by_interest_then_rate(peer_picker, make_peer, clock):
    """
    Of peers we're connected to, like libtorrent, ones we're interested in rank above ones
    we aren't, however fast those sent before, and then the faster ranks higher
    """
    useless_addr = Addr.parse("9.9.9.9", 80)
    addrs = [PUBLIC, OTHER_PUBLIC, useless_addr]
    peer_picker.found(addrs, peer_picker.info_hashes[0], PeerSource.TRACKER)
    fast, slow, useless = [make_peer(addr, connected=True) for addr in addrs]
    fast.interested = slow.interested = True
    for peer in (fast, slow, useless):
        peer_picker.connected(peer)
    useless.received = 10_000_000
    fast.received = 1_000_000
    clock.now += 10
    peer_picker.update_peers(clock.now, [fast, slow, useless])
    records = peer_picker._records
    assert records[PUBLIC].rank > records[OTHER_PUBLIC].rank > records[useless_addr].rank


@pytest.mark.parametrize("size", range(1, 6))
def test_ranked_list_removes_the_right_record(size):
    """
    In a list of records that rank in every possible pattern of ties,
    removed in every possible order, exactly the record asked for goes each time,
    and the rest stay in rank order
    """
    for ranks in itertools.product([0.1, 0.2, 0.3], repeat=size):
        # alike apart from their tiebreaks, so these decide which rank the same
        records = [
            _PeerRecord(
                Addr.parse(f"8.8.8.{i}", 80), PeerSource.TRACKER, [bytes(20)], tiebreak=rank
            )
            for i, rank in enumerate(ranks)
        ]
        for order in itertools.permutations(records):
            ranked = _RankedList()
            for record in records:
                ranked.add(record)
            left = list(records)
            for record in order:
                ranked.remove(record)
                left.remove(record)
                remaining = [ranked[i] for i in range(len(ranked))]
                assert sorted(remaining, key=id) == sorted(left, key=id)
                assert [r.rank for r in remaining] == sorted(r.rank for r in remaining)


RANKED_ABOVE = [
    pytest.param({"on_parole": True}, {"interesting": False}, id="interest before parole"),
    pytest.param({}, {"on_parole": True, "receive_rate": 100_000.0}, id="parole before rate"),
    pytest.param(
        {"receive_rate": 4000.0},
        {"receive_rate": 1900.0, "trust_points": MAX_TRUST},
        id="a faster band before trust",
    ),
    pytest.param(
        {"receive_rate": 1100.0, "trust_points": 1},
        {"receive_rate": 1900.0},
        id="within a band, trust before rate",
    ),
    pytest.param({"trust_points": 1, "choked": True}, {}, id="trust before choking"),
    pytest.param(
        {"received_at": 1.0}, {"choked": True, "received_at": 2.0}, id="choking before last heard"
    ),
    pytest.param({"received_at": 2.0}, {}, id="heard from later"),
]
"""
Pairs of connected peers, the first ranking above the second, each differing from
an interesting, unchoked peer, not on parole, sending 1100 bytes a second, in two
neighbouring ranks
"""


@pytest.mark.parametrize(("better", "worse"), RANKED_ABOVE)
def test_rank_order(better, worse):
    """
    Peers we're connected to rank by: interest, not being on parole, rate in powers of two,
    trust, not choking us, and how recently they sent us anything
    """
    base = {"interesting": True, "receive_rate": 1100.0, "choked": False, "received_at": 1.0}
    ranks = [
        _PeerRecord(
            PUBLIC, PeerSource.TRACKER, [bytes(20)], tiebreak=0.5, **{**base, **fields}
        ).rank
        for fields in (better, worse)
    ]
    assert ranks[0] > ranks[1]


async def test_update_peers_measures_choking_and_last_heard(peer_picker, make_peer, clock):
    """
    Of peers we're connected to that are otherwise alike, one that's choking us ranks lower,
    and then one we heard from less recently
    """
    peer_picker.found([PUBLIC, OTHER_PUBLIC], peer_picker.info_hashes[0], PeerSource.TRACKER)
    choking, unchoked = make_peer(PUBLIC, connected=True), make_peer(OTHER_PUBLIC, connected=True)
    for peer in (choking, unchoked):
        peer_picker.connected(peer)
    records = peer_picker._records
    # a tie goes the other way each time, so only what's measured can decide
    records[PUBLIC].tiebreak, records[OTHER_PUBLIC].tiebreak = 1.0, 0.0
    unchoked.choked = False
    clock.now += 10
    peer_picker.update_peers(clock.now, [choking, unchoked])
    assert records[OTHER_PUBLIC].rank > records[PUBLIC].rank
    records[PUBLIC].tiebreak, records[OTHER_PUBLIC].tiebreak = 0.0, 1.0
    choking.choked = False
    choking.received_at = clock.now
    peer_picker.update_peers(clock.now, [choking, unchoked])
    assert records[PUBLIC].rank > records[OTHER_PUBLIC].rank


async def test_peers_to_drop(peer_picker, make_peer, clock):
    """The worst peers to drop, worst first, as many as asked for, or all of them if fewer"""
    addrs = [PUBLIC, OTHER_PUBLIC, PRIVATE]
    peer_picker.found(addrs, peer_picker.info_hashes[0], PeerSource.TRACKER)
    fast, slow, slowest = peers = [make_peer(addr, connected=True) for addr in addrs]
    for peer in peers:
        peer_picker.connected(peer)
    fast.received = 1_000_000
    slow.received = 1_000
    clock.now += 10
    peer_picker.update_peers(clock.now, peers)
    assert peer_picker.peers_to_drop(peers, 2) == [slowest, slow]
    assert peer_picker.peers_to_drop(peers, 5) == [slowest, slow, fast]


@pytest.mark.network_policy
async def test_default_blocklist(peer_picker):
    """By default, addresses that can't be peers are blocked"""
    blocked = [
        "0.0.0.0",
        "224.0.0.1",
        "255.255.255.255",
        "::",
        "fe80::1",
        "ff02::1",
        "169.254.169.254",
    ]
    addrs = [Addr.parse(ip, 80) for ip in blocked]
    peer_picker.found(addrs, peer_picker.info_hashes[0], PeerSource.TRACKER)
    assert not peer_picker._records


@pytest.mark.parametrize(
    "config", [{"client": ClientConfig(ip_blocklist=[ip_network("10.0.0.0/8")])}], indirect=True
)
@pytest.mark.network_policy
async def test_configured_blocklist(peer_picker):
    """The configured blocklist replaces the defaults"""
    addrs = [Addr.parse("10.0.0.1", 80), Addr.parse("0.0.0.0", 80)]
    peer_picker.found(addrs, peer_picker.info_hashes[0], PeerSource.TRACKER)
    assert set(peer_picker._records) == {Addr.parse("0.0.0.0", 80)}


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
async def test_privileged_ports(peer_picker):
    """Like libtorrent, peers at privileged ports are only refused when we're told to"""
    addrs = [Addr.parse("10.0.0.1", port) for port in [22, 1023, 1024]]
    peer_picker.found(addrs, peer_picker.info_hashes[0], PeerSource.TRACKER)
    expected = {1024} if peer_picker.config.client.refuse_privileged_ports else {22, 1023, 1024}
    assert {addr.port for addr in peer_picker._records} == expected


# ---- smart ban ----

GOOD = b"g" * B
BAD = b"x" * B


def received(*blocks: tuple[bytes, Addr], index: int = 5) -> ReceivedPiece:
    """A piece made of these blocks, in order"""
    return ReceivedPiece(index, {i * B: block for i, block in enumerate(blocks)})


@pytest.mark.bans
def test_smart_ban_one_sender():
    ban = SmartBan()
    assert ban.checked(received((BAD, PUBLIC), (GOOD, PUBLIC)), ok=False) == {PUBLIC}


@pytest.mark.bans
def test_smart_ban_on_pass():
    """A peer whose block differs from the one in the piece that passed is to blame"""
    ban = SmartBan()
    assert ban.checked(received((BAD, PUBLIC), (GOOD, OTHER_PUBLIC)), ok=False) == set()
    assert ban.checked(received((GOOD, OTHER_PUBLIC), (GOOD, OTHER_PUBLIC)), ok=True) == {PUBLIC}
    # and it's forgotten once the piece passes
    assert ban.checked(received((GOOD, OTHER_PUBLIC), (GOOD, OTHER_PUBLIC)), ok=True) == set()


@pytest.mark.bans
def test_smart_ban_same_block_changed():
    """A peer that sends the same block with different data is to blame"""
    ban = SmartBan()
    assert ban.checked(received((BAD, PUBLIC), (GOOD, OTHER_PUBLIC)), ok=False) == set()
    assert ban.checked(received((b"y" * B, PUBLIC), (GOOD, OTHER_PUBLIC)), ok=False) == {PUBLIC}


@pytest.mark.bans
def test_smart_ban_keeps_pieces_apart():
    """A block is only compared with what was sent for the same block of the same piece"""
    ban = SmartBan()
    assert ban.checked(received((GOOD, PUBLIC), (BAD, OTHER_PUBLIC)), ok=False) == set()
    other_piece = received((b"6" * B, OTHER_PUBLIC), (b"6" * B, OTHER_PUBLIC), index=6)
    assert ban.checked(other_piece, ok=True) == set()
    passed = received((GOOD, OTHER_PUBLIC), (GOOD, OTHER_PUBLIC))
    assert ban.checked(passed, ok=True) == {OTHER_PUBLIC}


@pytest.mark.bans
async def test_trust_runs_out(peer_picker):
    """
    Like libtorrent, a peer gains a point of trust for each piece it sent that passed,
    and loses two for each that failed, which counts against everyone who sent it,
    and is banned once its trust is down to :data:`.BAN_TRUST`
    """
    peer_picker.found([PUBLIC, OTHER_PUBLIC], peer_picker.info_hashes[0], PeerSource.TRACKER)
    for index in range(2):
        peer_picker.checked(received((GOOD, PUBLIC), index=index), ok=True)
    for index in range(2, 5):
        peer_picker.checked(received((GOOD, PUBLIC), (GOOD, OTHER_PUBLIC), index=index), ok=False)
    assert not peer_picker.shared.is_banned(PUBLIC)
    assert not peer_picker.shared.is_banned(OTHER_PUBLIC)
    peer_picker.checked(received((GOOD, PUBLIC), (GOOD, OTHER_PUBLIC), index=5), ok=False)
    assert not peer_picker.shared.is_banned(PUBLIC)
    assert peer_picker.shared.is_banned(OTHER_PUBLIC)


@pytest.mark.parametrize(
    ("reason", "costs"),
    [
        (CloseReason.CONNECTION_LOST, True),
        (CloseReason.IDLE, True),
        (CloseReason.REQUESTS_TIMED_OUT, True),
        (CloseReason.PROTOCOL_ERROR, True),
        (CloseReason.TURNOVER, False),
        (CloseReason.NEEDED_ELSEWHERE, False),
        (CloseReason.STOPPING, False),
    ],
)
async def test_leaving_parole_costs_trust(peer_picker, make_peer, reason, costs):
    """
    A peer on parole loses a point of trust when its connection ends by its own doing,
    but not when we close it, or when it wasn't on parole
    """
    peer_picker.found([PUBLIC, OTHER_PUBLIC], peer_picker.info_hashes[0], PeerSource.TRACKER)
    peer_picker.checked(received((GOOD, PUBLIC), (GOOD, OTHER_PUBLIC)), ok=False)
    before = peer_picker._records[PUBLIC].trust_points
    peer_picker.ended(make_peer(PUBLIC, reason, connected=True))
    assert peer_picker._records[PUBLIC].trust_points == before - costs
    peer_picker.checked(received((GOOD, OTHER_PUBLIC), index=6), ok=True)
    before = peer_picker._records[OTHER_PUBLIC].trust_points
    peer_picker.ended(make_peer(OTHER_PUBLIC, reason, connected=True))
    assert peer_picker._records[OTHER_PUBLIC].trust_points == before


@pytest.mark.parametrize("reason", [CloseReason.CONNECT_FAILED, CloseReason.NO_HANDSHAKE])
async def test_not_connecting_on_parole_costs_nothing(peer_picker, make_peer, reason):
    """A peer on parole we never got a connection with loses no trust, since it sent nothing"""
    peer_picker.found([PUBLIC, OTHER_PUBLIC], peer_picker.info_hashes[0], PeerSource.TRACKER)
    peer_picker.checked(received((GOOD, PUBLIC), (GOOD, OTHER_PUBLIC)), ok=False)
    before = peer_picker._records[PUBLIC].trust_points
    peer_picker.ended(make_peer(PUBLIC, reason))
    assert peer_picker._records[PUBLIC].trust_points == before


@pytest.mark.parametrize("reason", [CloseReason.WASTED_DATA, CloseReason.TOO_MANY_REQUESTS])
@pytest.mark.bans
async def test_offences_cost_trust(peer_picker, make_peer, reason):
    """
    A connection closed for sending too much we didn't ask for, or too many requests,
    costs as much trust as a piece that failed, and counts as a failure
    """
    peer_picker.found([PUBLIC], peer_picker.info_hashes[0], PeerSource.TRACKER)
    peer_picker.ended(make_peer(PUBLIC, reason, connected=True))
    record = peer_picker._records[PUBLIC]
    assert (record.trust_points, record.failures) == (-2, 1)


@pytest.mark.bans
async def test_offences_on_parole_cost_trust_once(peer_picker, make_peer):
    """An offence by a peer on parole costs what any offence does, not that plus leaving parole"""
    peer_picker.found([PUBLIC, OTHER_PUBLIC], peer_picker.info_hashes[0], PeerSource.TRACKER)
    peer_picker.checked(received((GOOD, PUBLIC), (GOOD, OTHER_PUBLIC)), ok=False)
    before = peer_picker._records[PUBLIC].trust_points
    peer_picker.ended(make_peer(PUBLIC, CloseReason.WASTED_DATA, connected=True))
    assert peer_picker._records[PUBLIC].trust_points == before - 2


@pytest.mark.bans
async def test_offences_can_run_out_of_trust(peer_picker, make_peer):
    """Offending often enough runs a peer's trust out, so it's banned"""
    peer_picker.found([PUBLIC], peer_picker.info_hashes[0], PeerSource.TRACKER)
    # down to -6 after three
    for _ in range(3):
        peer_picker.ended(make_peer(PUBLIC, CloseReason.WASTED_DATA, connected=True))
    assert not peer_picker.shared.is_banned(PUBLIC)
    peer_picker.ended(make_peer(PUBLIC, CloseReason.TOO_MANY_REQUESTS, connected=True))
    assert peer_picker.shared.is_banned(PUBLIC)


@pytest.mark.bans
async def test_fibrillating_gets_a_ban(peer_picker, make_peer, clock):
    """
    A peer that chokes us again and again soon after unchoking us, while whether we're
    interested stays the same, is banned. One that chokes and unchokes us as fast, but each
    time in answer to us saying whether we're interested, like libtorrent, never is,
    and nor is one at the pace of BEP 3's choking, once every 10 seconds.
    """
    addrs = [PUBLIC, OTHER_PUBLIC, PRIVATE]
    peer_picker.found(addrs, peer_picker.info_hashes[0], PeerSource.TRACKER)
    steady, answering, flapping = [make_peer(addr, connected=True) for addr in addrs]
    for _ in range(100):
        clock.now += 5
        steady.choked = not steady.choked
        peer_picker.choke_message(steady, clock.now)
    for _ in range(100):
        clock.now += 0.001
        answering.interest_changed_at = clock.now
        clock.now += 0.001
        answering.choked = not answering.choked
        peer_picker.choke_message(answering, clock.now)
    assert not peer_picker.shared.is_banned(PUBLIC)
    assert not peer_picker.shared.is_banned(OTHER_PUBLIC)

    for _ in range(int(peer_picker.config.swarm.max_chokes) + 1):
        assert not peer_picker.shared.is_banned(PRIVATE)
        clock.now += 0.001
        for choked in (False, True):
            flapping.choked = choked
            peer_picker.choke_message(flapping, clock.now)
    assert peer_picker.shared.is_banned(PRIVATE)


async def test_our_own_address_is_given_up_at_once(peer_picker, make_peer):
    """An address that turns out to be our own is never tried again, and isn't banned"""
    peer_picker.found([PUBLIC], peer_picker.info_hashes[0], PeerSource.TRACKER)
    peer_picker.ended(make_peer(PUBLIC, CloseReason.OURSELVES))
    assert not peer_picker.pick(anyio.current_time() + 10**9, (), 1)
    assert not peer_picker.shared.is_banned(PUBLIC)


@pytest.mark.bans
async def test_leaving_parole_can_run_out_of_trust(peer_picker, make_peer):
    """Leaving while on parole often enough runs a peer's trust out, so it's banned"""
    peer_picker.found([PUBLIC, OTHER_PUBLIC], peer_picker.info_hashes[0], PeerSource.TRACKER)
    for index in range(3):
        peer_picker.checked(received((GOOD, PUBLIC), (GOOD, OTHER_PUBLIC), index=index), ok=False)
    # down to -6 from three failed pieces, so one more point bans it
    peer_picker.ended(make_peer(PUBLIC, CloseReason.CONNECTION_LOST, connected=True))
    assert peer_picker.shared.is_banned(PUBLIC)


@pytest.mark.bans
async def test_trust_is_capped(peer_picker):
    """
    Trust stops building at :data:`.MAX_TRUST`, so a peer that sent many good pieces
    is still banned after enough bad ones
    """
    peer_picker.found([PUBLIC, OTHER_PUBLIC], peer_picker.info_hashes[0], PeerSource.TRACKER)
    passed = MAX_TRUST + 2
    for index in range(passed):
        peer_picker.checked(received((GOOD, PUBLIC), index=index), ok=True)
    # from the most trust to the least, two points at a time
    failures = (MAX_TRUST - BAN_TRUST + 1) // 2
    for index in range(passed, passed + failures):
        assert not peer_picker.shared.is_banned(PUBLIC)
        peer_picker.checked(received((GOOD, PUBLIC), (GOOD, OTHER_PUBLIC), index=index), ok=False)
    assert peer_picker.shared.is_banned(PUBLIC)


@pytest.mark.bans
async def test_parole(peer_picker):
    """
    Like libtorrent, everyone who sent a piece that failed goes on parole, and comes off it
    once a piece it sent passes. Only changes are told.
    """
    peer_picker.found([PUBLIC, OTHER_PUBLIC], peer_picker.info_hashes[0], PeerSource.TRACKER)
    paroled, ended = Mock(), Mock()
    peer_picker.add_callback(Event.PAROLED, paroled)
    peer_picker.add_callback(Event.PAROLE_ENDED, ended)
    both = ((GOOD, PUBLIC), (GOOD, OTHER_PUBLIC))
    for index in range(2):
        peer_picker.checked(received(*both, index=index), ok=False)
    [[addrs]] = [call.args for call in paroled.call_args_list]
    assert set(addrs) == {PUBLIC, OTHER_PUBLIC}
    for index in range(2, 4):
        peer_picker.checked(received((GOOD, PUBLIC), index=index), ok=True)
    ended.assert_called_once_with([PUBLIC])
    assert peer_picker._records[OTHER_PUBLIC].on_parole


@pytest.mark.bans
async def test_banned_peers_arent_paroled(peer_picker):
    """A peer banned for a piece that failed isn't put on parole for it as well"""
    peer_picker.found([PUBLIC], peer_picker.info_hashes[0], PeerSource.TRACKER)
    paroled = Mock()
    peer_picker.add_callback(Event.PAROLED, paroled)
    peer_picker.checked(received((BAD, PUBLIC), (GOOD, PUBLIC)), ok=False)
    assert peer_picker.shared.is_banned(PUBLIC)
    paroled.assert_not_called()


@pytest.mark.bans
async def test_forgotten_peers_come_off_parole(peer_picker):
    """A peer on parole that's forgotten, like when it's banned, comes off parole"""
    peer_picker.found([PUBLIC, OTHER_PUBLIC], peer_picker.info_hashes[0], PeerSource.TRACKER)
    peer_picker.checked(received((GOOD, PUBLIC), (GOOD, OTHER_PUBLIC), index=0), ok=False)
    ended = Mock()
    peer_picker.add_callback(Event.PAROLE_ENDED, ended)
    peer_picker.shared.ban(PUBLIC, BanReason.BAD_DATA)
    ended.assert_called_once_with([PUBLIC])
