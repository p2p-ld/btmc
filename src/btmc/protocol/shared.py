"""What a client's torrents share"""

import json
import math
import os
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Literal, Never

import anyio
import httpx

from btmc.config import Config
from btmc.logging import init_logger
from btmc.protocol.events import CallbackMixin, Event
from btmc.types import Addr


class BanReason(StrEnum):
    """Why a peer was banned"""

    BAD_DATA = "sent bad data"
    MALFORMED_MESSAGE = "sent a malformed message"
    UNTRUSTED = "ran out of trust, from what it did wrong"
    FIBRILLATING = "choked and unchoked us too often"


type SharedEvent = Literal[Event.BAN]
"""What callbacks can be added for, see :class:`.Event`"""


class ByteLimit:
    """
    Bytes held of something, up to a limit, taken a whole amount at a time.
    Taking never waits, so whoever is turned away tries again later.

    Args:
        limit: the most bytes that can be held at once
    """

    def __init__(self, limit: int):
        self.limit = limit
        self.held = 0

    def reserve(self, n: int) -> bool:
        """Hold ``n`` more bytes, if they fit under the limit. Returns whether they did."""
        if self.held + n > self.limit:
            return False
        self.held += n
        return True

    def release(self, n: int) -> None:
        """Stop holding ``n`` bytes"""
        self.held -= n


@dataclass
class _TrackerBackoff:
    """A tracker that isn't answering"""

    wait: float
    """How long we waited after the last failure"""
    retry_at: float


class Shared(CallbackMixin[Never, SharedEvent]):
    """
    What a client's torrents share, and the only way they share anything:
    who we are, and all our limiters, including the memory for pieces.

    Args:
        config: settings
        peer_id: our peer id
        port: the port we announce. Defaults to the configured one.
        http: an HTTP client for announcing. Without one, each announce makes its own.
    """

    def __init__(
        self,
        config: Config,
        peer_id: bytes,
        port: int | None = None,
        http: httpx.AsyncClient | None = None,
    ):
        self.config = config
        self.peer_id = peer_id
        self.port = config.client.port if port is None else port
        self.http = http
        connections = config.peers.connections.client
        self.connections = anyio.CapacityLimiter(math.inf if connections is None else connections)
        """Peer connections across all torrents, once their handshake is read"""
        self.handshaking = anyio.CapacityLimiter(config.peers.max_handshaking)
        """Incoming connections waiting for their handshake, across all torrents"""
        self.lookups = anyio.CapacityLimiter(config.peers.max_lookups)
        """Peers given as host names being looked up, across all torrents"""
        announces = config.trackers.announces.client
        self.announces = anyio.CapacityLimiter(math.inf if announces is None else announces)
        """Announces in progress across all torrents"""
        self.hashing = anyio.CapacityLimiter(config.torrents.hash_threads)
        """
        Worker threads hash checking pieces, across all torrents.
        Pass it as the ``limiter`` of ``anyio.to_thread.run_sync``.
        """
        self.files = anyio.CapacityLimiter(config.torrents.max_open_files)
        """Torrents' files open at once, across all torrents, see :class:`.PieceStore`"""
        self.buffered = ByteLimit(config.torrents.max_buffered_bytes)
        """
        Memory for the pieces being fetched or checked, across all torrents,
        see :class:`.PiecePicker`
        """
        self._banned: set[Addr] = set()
        self._tracker_backoffs: dict[str, _TrackerBackoff] = {}
        self._log = init_logger("protocol.shared", config)
        super().__init__(SharedEvent)

    def ban(self, addr: Addr, reason: BanReason) -> None:
        """Stop every torrent from connecting to a peer"""
        self._log.warning("banning %s: %s", addr, reason)
        self._banned.add(addr)
        self._call(Event.BAN, addr, reason)

    def is_banned(self, addr: Addr) -> bool:
        return addr in self._banned

    def is_blocked(self, addr: Addr) -> bool:
        """
        Whether an address is in :attr:`.ClientConfig.ip_blocklist`,
        so no torrent connects to it
        """
        return any(addr.ip in net for net in self.config.client.ip_blocklist)

    def tracker_ready_at(self, url: str) -> float:
        """When torrents can announce to a tracker, which is in the past unless it's backed off"""
        backoff = self._tracker_backoffs.get(url)
        return 0 if backoff is None else backoff.retry_at

    def announced(self, url: str, now: float, *, answered: bool = True) -> None:
        """
        How an announce to a tracker went. A tracker that answers is ready again.
        One that doesn't is backed off for every torrent,
        twice as long for each failure in a row.
        """
        if answered:
            self._tracker_backoffs.pop(url, None)
            return
        backoff = self._tracker_backoffs.get(url)
        if backoff is None:
            self._tracker_backoffs[url] = _TrackerBackoff(
                self.config.trackers.backoff, now + self.config.trackers.backoff
            )
        # other torrents' announces that were already on their way when it went down
        # fail at about the same time, and only the first counts
        elif now >= backoff.retry_at:
            backoff.wait = min(backoff.wait * 2, self.config.trackers.max_backoff)
            backoff.retry_at = now + backoff.wait

    def save(self, path: Path) -> None:
        """
        Write what should outlast the client, like banned peers.
        Blocks, so run it in a worker thread.
        """
        tmp = path.with_name(path.name + ".tmp")
        banned = sorted([str(addr.ip), addr.port] for addr in self._banned)
        tmp.write_text(json.dumps({"banned": banned}))
        os.replace(tmp, path)

    def load(self, path: Path) -> None:
        """
        Read what :meth:`.save` wrote, if there's anything there.
        If what's there can't be read, it's logged and nothing is loaded,
        and the next save replaces it. Raises OSError if the file can't be opened.
        Blocks, so run it in a worker thread.
        """
        if not path.exists():
            return
        try:
            state = json.loads(path.read_text())
            banned = {Addr.parse(ip, port) for ip, port in state["banned"]}
        # whatever's wrong with what's in it, which might not even be a dict
        except (ValueError, TypeError, KeyError) as e:
            self._log.error("can't read the state in %s, starting without it: %r", path, e)
            return
        self._banned |= banned
