"""Tracking the quality of peers, picking which to connect to and which to cycle out."""

import bisect
import math
import random
from collections import Counter
from collections.abc import Collection
from dataclasses import dataclass, field
from enum import Flag, auto
from operator import attrgetter
from typing import Any, NamedTuple

import anyio
from torrent_models import Torrent

from btmc.logging import init_logger
from btmc.protocol.peer import Peer
from btmc.protocol.shared import Shared
from btmc.types import Addr
from btmc.utils import info_hashes, torrent_name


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


class Candidate(NamedTuple):
    """A peer to connect to, and the info hash to handshake with"""

    addr: Addr
    info_hash: bytes


class _Rank(NamedTuple):
    """How good a peer is to connect to, compared in order, higher is better"""

    fewer_failures: int
    """Minus its failures in a row"""
    sooner_retry: float
    """
    Minus when it can be tried again, so never having been tried is best,
    and of peers that have failed as often, the one that's waited longest goes first
    """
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
    retry_after: float = 0
    """When it can be tried again, after its last connection"""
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
            self.local,
            self.sources.value,
            self.tiebreak,
        )


class PeerPicker:
    """
    The peers a torrent knows of, and which of them to connect to next.

    Its :class:`.Swarm` tells it about peers through the swarm's events: peers found
    (:attr:`.Event.PEERS_FOUND`), connections made (:attr:`.Event.CONNECTED`),
    and connections ending (:attr:`.Event.CONNECT_FAILED` and :attr:`.Event.DISCONNECTED`).
    The swarm asks it for peers to fill its free places with :meth:`.pick`, and whether to take
    a connection a peer made to us with :meth:`.accept`, giving it the peers it's connected to,
    so it only gives the swarm peers it should connect to.

    Every peer it knows is in one ranked list, see :attr:`_Rank`.

    After a connection ends, the peer waits :attr:`.SwarmConfig.retry` before it's tried again.
    If the connection failed, see :attr:`.CloseReason.failed`, it waits
    :attr:`.SwarmConfig.backoff` instead, doubled for each failure in a row,
    and after :attr:`.SwarmConfig.max_failures` it's given up on for good.
    A successful connection resets its failure count.

    It knows :attr:`.SwarmConfig.max_candidates` peers at most,
    and forgets the worst peers with known failures when new peers would go above the limit.

    Args:
        torrent: the torrent
        shared: what this torrent shares with the client's other torrents:
            settings, and banned and blocked addresses
    """

    def __init__(self, torrent: Torrent[Any], shared: Shared):
        self.shared = shared
        self.config = shared.config
        self._log = init_logger("protocol.peer_picker", self.config, torrent_name(torrent))
        self.info_hashes = info_hashes(torrent)
        self._records: dict[Addr, _PeerRecord] = {}
        """Every peer we know of"""
        self._ranked: list[_PeerRecord] = []
        """
        The same peers, sorted by their rank, best last.
        Only changed by :meth:`._add` and :meth:`._forget`.
        """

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
                    # the worst peer makes room if it has failed,
                    # but if it hasn't failed, we don't know if it's any worse than this one
                    if not self._ranked or not self._ranked[0].failures:
                        self._log.debug("At max candidates, dropping peer %s", addr)
                        continue
                    self._forget(self._ranked[0])
                self._add(_PeerRecord(addr, source, [info_hash]))
                continue

            # a peer we know already: only a new source or infohash is new information
            if info_hash not in record.info_hashes:
                record.info_hashes.append(info_hash)
                record.info_hashes.sort(key=self.info_hashes.index)
            if source not in record.sources:
                record.sources |= source
                self._resort(record)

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
                # have failed more: below everything that ranks at least this low
                lowest = _Rank(-record.failures, -math.inf, False, 0, -math.inf)
                i = bisect.bisect_left(self._ranked, lowest, key=attrgetter("rank")) - 1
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
        if addr not in self._records:
            self._add(_PeerRecord(addr, PeerSource.INCOMING, [info_hash]))
        return True

    def connected(self, peer: Peer) -> None:
        """A connection was made, so the peer works, and its failures are forgiven"""
        record = self._records.get(peer.addr)
        # it may have been forgotten to make room while we connected to it
        if record is None or not record.failures:
            return
        record.failures = 0
        self._resort(record)

    def ended(self, peer: Peer) -> None:
        """
        A connection ended, whether it was made or not, so the peer waits before it's tried
        again, and is given up on if it's failed too many times. A peer we can only know
        from connecting to us is forgotten.
        """
        record = self._records.get(peer.addr)
        if record is None:
            # banned, or forgotten to make room, while we were connected to it
            return
        if not record.sources.connectable:
            self._forget(record)
            return
        if peer.close_reason is not None and peer.close_reason.failed:
            record.failures += 1
        if peer.connected_at is None:
            # if it's in more than one of a hybrid's swarms, it might not be in the one we tried
            record.info_hashes.append(record.info_hashes.pop(0))
        swarm = self.config.swarm
        wait = swarm.backoff * 2**record.failures if record.failures else swarm.retry
        record.retry_after = anyio.current_time() + wait
        self._resort(record)

    def banned(self, addr: Addr) -> None:
        """A peer was banned, so it's forgotten"""
        record = self._records.get(addr)
        if record is not None:
            self._forget(record)

    def _add(self, record: _PeerRecord) -> None:
        self._records[record.addr] = record
        # ensure the rank is fresh when we add it,
        # as mutating a record and re-adding it is how we re-sort
        record.rerank()
        bisect.insort(self._ranked, record, key=attrgetter("rank"))

    def _forget(self, record: _PeerRecord) -> None:
        # found by the rank it was added with, which it keeps until it's added again
        # slower in the best case than list.remove(), but much faster than the worst case
        i = bisect.bisect_left(self._ranked, record.rank, key=attrgetter("rank"))
        # peers only rank the same by chance, so if it's not the first, it's soon after
        while self._ranked[i] is not record:
            i += 1
        del self._ranked[i]
        del self._records[record.addr]

    def _resort(self, record: _PeerRecord) -> None:
        """Put a peer in its place again, after what it ranks by has changed"""
        self._forget(record)
        self._add(record)
