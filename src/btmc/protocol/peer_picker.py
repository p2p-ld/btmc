"""Tracking the quality of peers, picking which to connect to and which to cycle out."""

from __future__ import annotations

import bisect
import hashlib
import random
from collections import Counter
from collections.abc import Collection
from dataclasses import dataclass, field
from enum import Flag, auto
from operator import attrgetter
from typing import TYPE_CHECKING, Any, Literal, NamedTuple, Never

import anyio
from torrent_models import Torrent

from btmc.logging import init_logger
from btmc.protocol.events import CallbackMixin, Event
from btmc.protocol.peer import CloseReason, Peer, PeerState
from btmc.protocol.shared import BanReason, Shared
from btmc.types import Addr, Block
from btmc.utils import info_hashes, torrent_name

if TYPE_CHECKING:
    from btmc.protocol.torrent import ReceivedPiece


class PeerSource(Flag):
    """
    Where we heard of a peer, which can be several places.
    Between peers that are otherwise as good, ones from later sources are tried first.
    """

    INCOMING = auto()
    """It connected to us, from a port it probably doesn't listen on"""
    TRACKER = auto()
    KNOWN = auto()
    """Given to the torrent to connect to, see ``known_peers``"""

    @property
    def connectable(self) -> bool:
        """Whether we can connect to the peer, which we can't if it only ever connected to us"""
        return bool(self & ~PeerSource.INCOMING)


MAX_TRUST = 8
"""The most trust a peer can build up, from pieces it sent that passed, like libtorrent"""
BAN_TRUST = -7
"""A peer whose trust falls this low, from pieces it sent that failed, is banned, like libtorrent"""

type PeerPickerEvent = Literal[Event.BAN, Event.PAROLED, Event.PAROLE_ENDED]
"""What callbacks can be added for, see :class:`.Event`"""


class Candidate(NamedTuple):
    """A peer to connect to, and the info hash to handshake with"""

    addr: Addr
    info_hash: bytes


class _Rank(NamedTuple):
    """
    How good a peer is, to connect to or to stay connected to,
    compared in order, higher is better
    """

    failures: int
    """-1 * number of failures (fewer failures are better)"""
    retry_after: float
    """-1 * the retry after time (peers that retry sooner are better)"""
    interesting: bool
    """Whether we're interested in it, see :attr:`._PeerRecord.interesting`"""
    not_on_parole: bool
    """Whether it isn't on parole, see :attr:`._PeerRecord.on_parole`"""
    rate_band: int
    """
    How fast it sends us blocks, see :attr:`._PeerRecord.receive_rate`, in powers of two:
    peers within about twice each other's rate rank the same here, 
    so it is possible for following fields to actually contribute to the ranking.
    We only care about "roughly how fast this peer goes" on balance with 
    following fields like trust and chokedness.
    """
    trust_points: int
    """How much we trust it to send good data, see :attr:`._PeerRecord.trust_points`"""
    unchoked: bool
    """Whether it isn't choking us, see :attr:`._PeerRecord.choked`"""
    received_at: float
    """When it last sent us anything, the later the better"""
    local: bool
    """Whether it's on a private network, like ours"""
    source: int
    """Its :class:`.PeerSource` s, the later ones higher"""
    tiebreak: float


@dataclass(eq=False)
class _PeerRecord:
    """What we know of a peer, across its connections"""

    addr: Addr
    sources: PeerSource
    info_hashes: list[bytes]
    """The torrent's info hashes the peer is in the swarm for. The first is tried next."""
    failures: int = 0
    """Connections in a row that failed, see :attr:`.CloseReason.failed`"""
    trust_points: int = 0
    """
    How much we trust it to send good data, more is better. See :meth:`.trust` and :meth:`.distrust`
    """
    on_parole: bool = False
    """Whether this peer is on parole or not, see :class:`.PiecePicker`."""
    retry_after: float = 0
    """When it can be tried again, after its last connection, or 0 while it's connected"""
    receive_rate: float = 0
    """
    Bytes per second of blocks it sends us, averaged so that what it sent longer ago
    counts for less, see :attr:`.SwarmConfig.turnover_rate_half_life`
    """
    choked: bool = True
    """Whether it's choking us, as of the last :meth:`.PeerPicker.update_peers`"""
    received_at: float = 0
    """When it last sent us anything, as of the last :meth:`.PeerPicker.update_peers`"""
    interesting: bool = False
    """
    Whether we're interested in it, because it has pieces we want, see :attr:`.Peer.interested`,
    like libtorrent's ``is_interesting``, as of the last :meth:`.PeerPicker.update_peers`
    """
    total_received: int = 0
    """Total bytes received by this peer, stored to update rates over time"""
    updated_at: float = 0
    """When :attr:`.receive_rate` was last worked out"""
    chokes: float = 0
    """
    Chokes it sent us lately that didn't answer a change in our interest, each counting half
    as much every :attr:`.SwarmConfig.choke_half_life`, see :meth:`.update_chokes`
    """
    choke_at: float = 0
    """When it last sent one of those chokes"""
    unchoked_at: float = 0
    """When it last unchoked us"""
    tiebreak: float = field(default_factory=random.random)
    """Orders peers that are otherwise as good at random, so a peer can't choose to go first"""
    local: bool = field(init=False)
    """Whether it's on a private network, like ours"""
    rank: _Rank = field(init=False)
    """
    How good the peer is to connect to, higher is better, see :class:`.PeerPicker`,
    as of the last :meth:`.rerank`
    """

    def __post_init__(self) -> None:
        # slow to work out, and its address never changes
        self.local = self.addr.ip.is_private
        self.rerank()

    def rerank(self) -> None:
        """Work out :attr:`.rank` again, from what we know of the peer now"""
        self.rank = _Rank(
            -self.failures,
            -self.retry_after,
            self.interesting,
            not self.on_parole,
            int(self.receive_rate).bit_length(),  # round down, power of two
            self.trust_points,
            not self.choked,
            self.received_at,
            self.local,
            self.sources.value,
            self.tiebreak,
        )

    def update_received(self, received: int, now: float, half_life: float) -> None:
        """
        Update the receive rate, exponentially weighted by recency

        Args:
            received (int): The *total* received bytes of the peer
            now (float): The current time, seconds
            half_life (float): The half-life of the receive_rate estimate
        """
        if now > self.updated_at:
            # what it sent since we last looked, as a rate, mixed in with what it sent before,
            # which counts for half as much every half life
            keep = 0.5 ** ((now - self.updated_at) / half_life)
            recent = (received - self.total_received) / (now - self.updated_at)
            self.receive_rate = keep * self.receive_rate + (1 - keep) * recent
            self.total_received = received
            self.updated_at = now

    def update_chokes(
        self, choked: bool, interest_changed_at: float, now: float, half_life: float
    ) -> None:
        """
        Count a choke or an unchoke it just sent, with the chokes counted before counting
        half as much for every ``half_life`` since the last.
        Only a choke counts, and only if our interest hasn't changed since it last unchoked us:
        a working client, like libtorrent, chokes and unchokes us straight away
        when we say whether we're interested.
        """
        if not choked:
            self.unchoked_at = now
            return
        if interest_changed_at > self.unchoked_at:
            return
        keep = 0.5 ** ((now - self.choke_at) / half_life)
        self.chokes = keep * self.chokes + 1
        self.choke_at = now

    def trust(self, n: int = 1) -> None:
        """Increment trust, up to :data:`.MAX_TRUST`"""
        self.trust_points = min(self.trust_points + abs(n), MAX_TRUST)

    def distrust(self, n: int = 2) -> bool:
        """
        Decrement trust.

        Returns ``True`` if its trust has run out, at :data:`.BAN_TRUST`,
        and the peer should be banned.
        """
        self.trust_points = max(self.trust_points - abs(n), BAN_TRUST)
        return self.trust_points <= BAN_TRUST

    def reset(self, now: float) -> None:
        """After some connection, reset the mutable counts of a ranking"""
        self.failures = 0
        self.retry_after = 0
        self.total_received = 0
        self.updated_at = now


class _RankedList:
    """
    Peer records sorted by their :attr:`._PeerRecord.rank`, best last.

    A record keeps the rank it was added with, which is how it's found again,
    so after what it ranks by changes, it's put in its place again with :meth:`.resort`.
    """

    def __init__(self) -> None:
        self._records: list[_PeerRecord] = []

    def __len__(self) -> int:
        return len(self._records)

    def __getitem__(self, i: int) -> _PeerRecord:
        return self._records[i]

    def add(self, record: _PeerRecord) -> None:
        record.rerank()
        bisect.insort(self._records, record, key=attrgetter("rank"))

    def remove(self, record: _PeerRecord) -> None:
        # found by the rank it was added with: slower in the best case than list.remove(),
        # but much faster than the worst case
        i = self.bisect_left(record.rank)
        # peers only rank the same by chance, so if it's not the first, it's soon after
        try:
            while self._records[i] is not record:
                i += 1
        except IndexError as e:
            raise ValueError(f"{record.addr} is not in the peer candidates list!") from e

        del self._records[i]

    def resort(self, record: _PeerRecord) -> None:
        """Put a record in its place again, after what it ranks by has changed"""
        self.remove(record)
        self.add(record)

    def bisect_left(self, rank: tuple[Any, ...]) -> int:
        """
        Where a record of this rank would go, before any that rank the same.
        The rank can be just its first fields.
        """
        return bisect.bisect_left(self._records, rank, key=attrgetter("rank"))


class PeerPicker(CallbackMixin[Never, PeerPickerEvent]):
    """
    The peers a torrent knows of, and which of them to connect to next.

    Its :class:`.Swarm` tells it about peers through the swarm's events: peers found
    (:attr:`.Event.PEERS_FOUND`), connections made (:attr:`.Event.CONNECTED`),
    and connections ending (:attr:`.Event.CONNECT_FAILED` and :attr:`.Event.DISCONNECTED`).
    The swarm asks it for peers to fill its free places with :meth:`.pick`, and whether to take
    a connection a peer made to us with :meth:`.accept`, giving it the peers it's connected to,
    so it only gives the swarm peers it should connect to.

    Handles all peer quality and banning logic, including parole (see :class:`.PiecePicker`),
    and incrementing trust and distrust from bad data et al.
    Initiates peer bans by emitting :attr:`.Event.BAN` events,
    and parole by emitting :attr:`.Event.PAROLED` and `:attr:`.Event.PAROLE_ENDED` .

    Every peer it knows is in one ranked list, see :attr:`_Rank`, whether we're connected to it
    or not. The swarm measures the peers it's connected to with :meth:`.update_peers`, so slow
    peers and peers with nothing we want rank lower, and asks which of them to drop for better
    ones with :meth:`.peers_to_drop`.

    After a connection ends, the peer waits :attr:`.SwarmConfig.retry` before it's tried again.
    If the connection failed, see :attr:`.CloseReason.failed`, it waits
    :attr:`.SwarmConfig.backoff` instead, doubled for each failure in a row,
    and after :attr:`.SwarmConfig.max_failures` it's given up on for good.
    A successful connection resets its failure count.

    It knows :attr:`.SwarmConfig.max_candidates` peers at most.
    When it's full, a new peer takes the place of the worst peer if we gave up on it,
    or it failed and is waiting to be tried again, and is left out otherwise.

    Args:
        torrent: the torrent
        shared: what this torrent shares with the client's other torrents:
            settings, and banned and blocked addresses
    """

    def __init__(self, torrent: Torrent[Any], shared: Shared):
        self.shared = shared
        self.config = shared.config
        self._log = init_logger("protocol.peer_picker", self.config, torrent_name(torrent))
        super().__init__(PeerPickerEvent)
        self.info_hashes = info_hashes(torrent)
        self._records: dict[Addr, _PeerRecord] = {}
        """Every peer we know of"""
        self._smart_ban = SmartBan()
        self._ranked = _RankedList()
        """The same peers, by rank. Only :meth:`._add` and :meth:`._forget` add and remove them."""

    def found(self, addrs: list[Addr], info_hash: bytes, source: PeerSource) -> None:
        """
        The Lord has delivered us new peers, let us be thankful.
        Unless they are banned or forbidden, then let us be wrathful and drop them.
        """
        client = self.config.client
        for addr in addrs:
            if (
                self.shared.is_banned(addr)
                or self.shared.is_blocked(addr)
                or (client.refuse_privileged_ports and addr.port in client.privileged_ports)
            ):
                self._log.debug("Dropping banned or blocked peer %s", addr)
                continue
            record = self._records.get(addr)
            if record is None:
                if len(self._records) >= self.config.swarm.max_candidates:
                    # the worst peer makes room if we gave up on it, or it failed and is waiting,
                    # which a peer we're connected to never is, see the class's docs.
                    # one that hasn't failed is no worse than this one, as far as we know
                    worst = self._ranked[0] if self._ranked else None
                    if worst is None or not (
                        worst.failures >= self.config.swarm.max_failures
                        or (worst.failures and worst.retry_after > anyio.current_time())
                    ):
                        self._log.debug("At max candidates, dropping peer %s", addr)
                        continue
                    self._forget(worst)
                self._add(_PeerRecord(addr, source, [info_hash]))
                continue

            # a peer we know already: only a new source or infohash is new information
            if info_hash not in record.info_hashes:
                record.info_hashes.append(info_hash)
                record.info_hashes.sort(key=self.info_hashes.index)
            if source not in record.sources:
                record.sources |= source
                self._ranked.resort(record)

    def pick(self, now: float, connected: Collection[Addr], n: float) -> list[Candidate]:
        """
        The best ``n`` peers to connect to now, best first, given the peers we're
        ``connected`` to, or fewer if fewer are ready. ``n`` can be :data:`math.inf`,
        for every peer that's ready.

        A peer isn't ready if it's connected, waiting to be tried again, given up on,
        or at an IP address with as many connections as it can have, counting the ones
        it picks, see :attr:`.Connections.ip`.
        """
        picked: list[Candidate] = []
        ip_limit = self.config.peers.connections.ip
        per_ip = Counter(addr.ip for addr in connected)
        i = len(self._ranked) - 1
        while i >= 0 and len(picked) < n:
            record = self._ranked[i]
            if record.failures >= self.config.swarm.max_failures:
                # the rest have failed at least as often, so they're given up on too
                break
            if record.retry_after > now:
                # the rest that have failed as often wait longer, so go on to ones that
                # have failed more: a rank's first field alone sorts before every rank
                # that starts with it
                i = self._ranked.bisect_left((record.rank.failures,)) - 1
                continue
            if (
                record.sources.connectable
                and record.addr not in connected
                and (ip_limit is None or per_ip[record.addr.ip] < ip_limit)
            ):
                picked.append(Candidate(record.addr, record.info_hashes[0]))
                per_ip[record.addr.ip] += 1
            i -= 1
        return picked

    def accept(self, addr: Addr, info_hash: bytes, connected: Collection[Addr]) -> bool:
        """
        Whether to take a connection a peer made to us, given the peers we're ``connected`` to:
        not if it's banned, we're connected to it already, or its IP address has as many
        connections as it can have.
        """
        ip_limit = self.config.peers.connections.ip
        if (
            self.shared.is_banned(addr)
            or addr in connected
            or (ip_limit is not None and sum(a.ip == addr.ip for a in connected) >= ip_limit)
        ):
            return False
        record = self._records.get(addr)
        if record is None:
            self._add(_PeerRecord(addr, PeerSource.INCOMING, [info_hash]))
        else:
            record.failures = 0
            record.retry_after = 0
            self._ranked.resort(record)
        return True

    def connected(self, peer: Peer) -> None:
        """
        A connection was made, so the peer works, and its failures are forgiven.
        From now on, how fast it sends us blocks counts in its rank, see :meth:`.update_peers`.
        """
        if (record := self._get_record(peer.addr)) is None:
            return
        record.reset(anyio.current_time())
        self._ranked.resort(record)

    def ended(self, peer: Peer) -> None:
        """
        A connection ended, whether it was made or not, so the peer waits before it's tried
        again, and is given up on if it's failed too many times. A peer we can only know
        from connecting to us is forgotten, and one that sent a malformed message,
        which no working client does, is banned. An address that turned out to be our own
        is given up on at once.

        A peer loses trust, like for a piece that failed, when its connection closed because
        it sent too much we didn't ask for, or too many requests, and is banned once its trust
        runs out. Otherwise, a peer on parole loses a point of trust when a connection it made
        with us ends by its own doing, see :attr:`.CloseReason.peer_caused`, since that throws
        away the piece it was fetching alone before we can tell whether it's good,
        see :meth:`.PiecePicker.disconnected`.
        """
        if (record := self._get_record(peer.addr)) is None:
            return
        if peer.close_reason is CloseReason.MALFORMED_MESSAGE:
            # it comes back from every torrent's shared bans to banned(), which forgets it
            self._call(Event.BAN, peer.addr, BanReason.MALFORMED_MESSAGE)
            return
        if peer.close_reason in (CloseReason.WASTED_DATA, CloseReason.TOO_MANY_REQUESTS):
            cost = 2
        elif (
            record.on_parole
            and peer.connected_at is not None
            and peer.close_reason is not None
            and peer.close_reason.peer_caused
        ):
            cost = 1
        else:
            cost = 0
        if cost and record.distrust(cost):
            self._call(Event.BAN, peer.addr, BanReason.UNTRUSTED)
            return
        if not record.sources.connectable:
            self._forget(record)
            return
        if peer.connected_at is None:
            # if it's in more than one of a hybrid's swarms, it might not be in the one we tried
            record.info_hashes.append(record.info_hashes.pop(0))
        swarm = self.config.swarm
        if peer.close_reason is CloseReason.OURSELVES:
            record.failures = swarm.max_failures
        elif peer.close_reason is not None and peer.close_reason.failed:
            record.failures += 1
        wait = swarm.backoff * 2**record.failures if record.failures else swarm.retry
        record.retry_after = anyio.current_time() + wait
        self._ranked.resort(record)

    def update_peers(self, now: float, peers: Collection[Peer]) -> None:
        """
        Measure how the ``peers`` we're connected to are doing, and rank them again:
        whether we're interested in them, and how fast they send us blocks.
        The only place either is worked out, so the swarm calls this as often as
        it wants ranks to be fresh, before :meth:`.peers_to_drop`.
        """
        # FIXME: This is probably super slow, likely optimize after getting behavior in place
        swarm = self.config.swarm
        for peer in peers:
            if peer.state is not PeerState.CONNECTED:
                continue
            if (record := self._get_record(peer.addr)) is None:
                continue
            record.interesting = peer.interested
            record.choked = peer.choked
            record.received_at = peer.received_at
            record.update_received(peer.received, now, swarm.turnover_rate_half_life)
            self._ranked.resort(record)

    def choke_message(self, peer: Peer, now: float) -> None:
        """
        A peer sent us a choke or an unchoke. One that chokes us much faster than BEP 3's
        choking, which changes who it chokes once every 10 seconds, is banned:
        more than :attr:`.SwarmConfig.max_chokes` in quick succession, not counting
        chokes that answer a change in our interest, see :meth:`._PeerRecord.update_chokes`.
        """
        if (record := self._get_record(peer.addr)) is None:
            return
        record.update_chokes(
            peer.choked, peer.interest_changed_at, now, self.config.swarm.choke_half_life
        )
        if record.chokes > self.config.swarm.max_chokes:
            self._call(Event.BAN, peer.addr, BanReason.FIBRILLATING)

    def peers_to_drop(self, peers: Collection[Peer], n: int) -> list[Peer]:
        """
        The ``n`` worst of the ``peers`` we're connected to, worst first, or all of them
        if there are fewer, for the swarm to drop for better ones.
        They're judged by their ranks as of the last :meth:`.update_peers`.
        """
        ranked: list[tuple[_PeerRecord, Peer]] = []
        for peer in peers:
            if (record := self._get_record(peer.addr)) is None:
                continue
            ranked.append((record, peer))
        ranked.sort(key=lambda each: each[0].rank)
        return [peer for _, peer in ranked[:n]]

    def checked(self, piece: ReceivedPiece, ok: bool) -> None:
        """
        How a piece's hash check went. Whoever sent its blocks gains trust if it passed,
        and is distrusted if it failed, like libtorrent.

        A peer is banned for bad data once its trust runs out,
        or when :class:`.SmartBan` blames it.
        Before a ban, a peer goes on parole if the piece failed, and comes off it if it passed.
        """
        banned = self._smart_ban.checked(piece, ok)
        paroled = not ok
        parole_changed: list[Addr] = []
        for addr in piece.senders:
            # forgotten if it was banned, or we can only know it from connecting to us
            if (record := self._records.get(addr)) is None:
                continue
            if ok:
                record.trust()
            elif record.distrust():
                # returns true if distrust has reached the ban threshold
                banned.add(addr)

            if addr not in banned and record.on_parole is not paroled:
                record.on_parole = paroled
                parole_changed.append(addr)

        if parole_changed:
            self._call(Event.PAROLE_ENDED if ok else Event.PAROLED, parole_changed)
        for addr in banned:
            self._call(Event.BAN, addr, BanReason.BAD_DATA)

    def banned(self, addr: Addr, reason: BanReason) -> None:
        """
        A peer was banned by any torrent, so it's forgotten,
        even while we're connected to it, since the swarm closes that connection
        """
        record = self._records.get(addr)
        if record is not None:
            self._forget(record)

    def _get_record(self, addr: Addr) -> _PeerRecord | None:
        """
        The record of a peer in the swarm, which it has unless it's banned,
        and its connection is closing. Without one otherwise, it's a bug, which is logged.
        """
        record = self._records.get(addr)
        if record is None and not self.shared.is_banned(addr):
            self._log.warning("Peer %s has no record! this is almost certainly a bug!", addr)
        return record

    def _add(self, record: _PeerRecord) -> None:
        self._records[record.addr] = record
        self._ranked.add(record)

    def _forget(self, record: _PeerRecord) -> None:
        """Forget a peer, ending its parole if it's on it"""
        self._ranked.remove(record)
        del self._records[record.addr]
        if record.on_parole:
            self._call(Event.PAROLE_ENDED, [record.addr])


class SmartBan:
    """
    Works out who sent bad data, from the pieces that fail their hash check,
    like libtorrent's smart ban plugin.

    A failed piece with only one sender is that peer's fault. When a failed piece has several,
    we remember a hash of each block and who sent it. A peer is to blame if it sends
    the same block again with different data, or if the piece passes later
    and the block it sent before doesn't match.
    """

    def __init__(self) -> None:
        self._failed: dict[Block, dict[Addr, bytes]] = {}
        """Block -> who sent it in a failed piece -> the hash of what they sent"""

    def checked(self, piece: ReceivedPiece, ok: bool) -> set[Addr]:
        """
        Record a piece's hash check, returning the peers to ban, if any.

        Peers are returned in the banned set if:
        * All blocks were sent by a single peer and ok == False
        * A peer had previously been part of a failing check,
          and the data they sent differed from the last time.
          Regardless of whether the piece is ok now,
          we know the peer is full of shit and they get banned.
        """
        if not ok and len(piece.senders) == 1:
            return piece.senders
        banned = set()
        for begin, (block, sender) in piece.blocks.items():
            key = Block(piece.index, begin, len(block))
            if ok:
                if sent := self._failed.pop(key, None):
                    digest = hashlib.sha1(block).digest()
                    banned |= {addr for addr, before in sent.items() if before != digest}
            else:
                digest = hashlib.sha1(block).digest()
                sent = self._failed.setdefault(key, {})
                if sent.get(sender, digest) != digest:
                    banned.add(sender)
                sent[sender] = digest
        return banned
