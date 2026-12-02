from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal, overload

import anyio
from anyio.abc import TaskGroup
from anyio.streams.buffered import BufferedByteStream
from torrent_models import Torrent

from btmc.callbacks import CallbackMixin
from btmc.exceptions import TrackerError, TrackerRefused
from btmc.logging import init_logger
from btmc.protocol.messages import (
    AnnounceEvent,
    AnnounceRequest,
    Bitfield,
    BitfieldMessage,
    Handshake,
    Have,
    PeerMessage,
    Piece,
    Request,
    Unchoke,
)
from btmc.protocol.peer import CloseReason, ConnectionCallback, Peer
from btmc.protocol.picker import PiecePicker, PieceState
from btmc.protocol.shared import BanReason, Shared
from btmc.protocol.tracker import announce, check_url
from btmc.types import Addr, AnyAddr, Block, DomainAddr, PieceIndex
from btmc.utils import info_hashes, torrent_name

type SwarmEvent = Literal["block", "connected", "disconnected"]
"""
What callbacks can be added for, see :meth:`.Swarm.add_callback`

- ``"block"``: a block we asked for arrived. Called with the block, its data,
  and the address of the peer that sent it.
- ``"connected"``: a peer's connection was made, see :data:`.PeerEvent`. Called with the peer.
- ``"disconnected"``: a peer that was ``"connected"`` has gone, and isn't in
  :attr:`.Swarm.peers` any more. Called with the peer.
"""

type BlockCallback = Callable[[Block, bytes, Addr], None]


@dataclass
class _Candidate:
    """A peer we could connect to"""

    info_hashes: list[bytes]
    failures: int = 0
    retry_at: float = 0


class Swarm(CallbackMixin[SwarmEvent, ...]):
    """
    Manages the peers of one torrent

    Handles announcing, connecting and creating peers from the listener socket.
    Distributes wanted blocks and pieces from the :class:`.PiecePicker`,
    and forwards blocks up to the :class:`.TorrentState` for storage and checking.

    Does resource management, ensuring that checked-out connections
    don't get stuck on inactive peers.

    Treats the v1 and v2 swarms of a hybrid torrent as interchangeable,
    depending on what peers support.

    Its tasks, all in one task group until it's stopped:

    - one per connection, running the peer, which connects, hands each message that arrives
      to :meth:`._handle_message` and the requests it won't answer to :meth:`._released`,
      and closes itself
    - one per tracker and info hash, announcing while anything is wanted
    - one per known peer given as a host name, looking it up
    - a heartbeat, every :attr:`.SwarmConfig.connect_interval`, for what depends on time:
      retrying peers whose backoff has run out, and giving up connections
      other torrents are waiting for

    Args:
        torrent: the torrent
        picker: the torrent's pieces
        shared: what this torrent shares with the client's other torrents
        trackers: tracker tiers to use instead of the torrent's own
        known_peers: peers to connect to without asking a tracker
    """

    def __init__(
        self,
        torrent: Torrent[Any],
        picker: PiecePicker,
        shared: Shared,
        *,
        trackers: list[list[str]] | None = None,
        known_peers: Sequence[AnyAddr] = (),
    ):
        self.picker = picker
        picker.add_callback(PieceState.OPEN, self._opened)
        picker.add_callback(PieceState.HAVE, self._had)
        self.shared = shared
        shared.add_callback("ban", self._banned)

        self.config = shared.config
        self._log = init_logger("protocol.swarm", self.config, torrent_name(torrent))
        super().__init__(SwarmEvent)
        self.n_pieces = torrent.layout.n_pieces
        self.piece_length = torrent.info.piece_length
        self.info_hashes = info_hashes(torrent)
        self.trackers: list[str] = self._checked_trackers(
            torrent.flat_trackers if trackers is None else trackers
        )
        """
        Every tracker's url, apart from ones we can't announce to.
        We announce to all of them at once, like qBittorrent, rather than one tier at a time.
        """
        self.known_peers = list(known_peers)
        """Peers to connect to without asking a tracker, which become candidates when it runs"""

        self.peers: dict[Addr, Peer] = {}
        self.announced: set[tuple[str, bytes]] = set()
        """(tracker, info hash) that know about us, so need telling when we stop"""
        self._downloaded = 0
        """Bytes of every block that's arrived, for announces"""

        self._candidates: dict[Addr, _Candidate] = {}
        self._tg: TaskGroup | None = None
        self._run_scope = anyio.CancelScope()
        self._stopped = anyio.Event()

    if TYPE_CHECKING:

        @overload  # type: ignore[override]
        def add_callback(self, event: Literal["block"], callback: BlockCallback) -> None: ...

        @overload
        def add_callback(
            self, event: Literal["connected", "disconnected"], callback: ConnectionCallback
        ) -> None: ...

        def add_callback(self, event: SwarmEvent, callback: Callable[..., None]) -> None: ...

        @overload  # type: ignore[override]
        def remove_callback(self, event: Literal["block"], callback: BlockCallback) -> None: ...

        @overload
        def remove_callback(
            self, event: Literal["connected", "disconnected"], callback: ConnectionCallback
        ) -> None: ...

        def remove_callback(self, event: SwarmEvent, callback: Callable[..., None]) -> None: ...

    async def run(self) -> None:
        """Run until stopped"""
        try:
            with self._run_scope:
                async with anyio.create_task_group() as self._tg:
                    for url in self.trackers:
                        for info_hash in self.info_hashes:
                            self._tg.start_soon(self._announce_loop, url, info_hash)
                    for addr in self.known_peers:
                        if isinstance(addr, DomainAddr):
                            self._tg.start_soon(self._resolve_candidate, addr, self.info_hashes)
                            continue
                        for info_hash in self.info_hashes:
                            self.add_candidate(addr, info_hash)
                    self._connect(anyio.current_time())
                    while True:
                        await anyio.sleep(self.config.swarm.connect_interval)
                        self._heartbeat(anyio.current_time())
        finally:
            self._tg = None
            # the client's other torrents can still ban peers after this one is gone
            self.shared.remove_callback("ban", self._banned)
            self._stopped.set()

    async def stop(self) -> None:
        """Close every connection, and tell the trackers we stopped"""
        self._run_scope.cancel()

        # announce stopped after the main run scope is canceled:
        # the picker shuts off first so that waiters from fetch et al. return
        # waiters should not care about us letting trackers know we're stopping.
        with anyio.CancelScope(shield=True):
            if self._tg is not None:
                await self._stopped.wait()
            with anyio.move_on_after(self.config.trackers.stopped_timeout):
                async with anyio.create_task_group() as tg:
                    for url, info_hash in list(self.announced):
                        tg.start_soon(self._announce_stopped, url, info_hash)

    def accept_connection(
        self, connection: BufferedByteStream, addr: Addr, handshake: Handshake
    ) -> bool:
        """
        Take an incoming connection, whose handshake was read already.
        False if we don't want it. Raises PeerError if we can't accept the handshake.
        """
        if not self._should_connect(addr, incoming=True):
            return False
        now = anyio.current_time()
        self._start_peer(
            Peer.from_incoming(addr, handshake, self.n_pieces, self.shared, now, connection)
        )
        return True

    def _heartbeat(self, now: float) -> None:
        self._give_up_connections()
        self._connect(now)

    def _connect(self, now: float) -> None:
        """Connect to the candidates that are ready, while we want more connections"""
        for addr, info_hash in self._ready_candidates(now):
            if self._should_connect(addr, incoming=False):
                self._start_peer(Peer(addr, info_hash, self.n_pieces, self.shared, now))

    def _give_up_connections(self) -> None:
        """If nothing is wanted and other torrents are waiting for a connection, close ours"""
        if not self.picker.n_wanted and self.shared.connections.statistics().tasks_waiting:
            for peer in self.peers.values():
                peer.close(CloseReason.NEEDED_ELSEWHERE)

    # ---- peers ----

    def add_candidate(self, addr: Addr, info_hash: bytes) -> None:
        """
        A peer we could connect to, in the swarm for an info hash,
        unless it's banned or blocked
        """
        if self.shared.is_banned(addr) or self.shared.is_blocked(addr):
            return
        candidate = self._candidates.setdefault(addr, _Candidate(info_hashes=[]))
        if info_hash not in candidate.info_hashes:
            candidate.info_hashes.append(info_hash)
            candidate.info_hashes.sort(key=self.info_hashes.index)

    async def _resolve_candidate(self, name: DomainAddr, info_hashes: Sequence[bytes]) -> None:
        """Look up a peer given by host name, and add the address it points to as a candidate"""
        try:
            with anyio.fail_after(self.config.peers.connect_timeout):
                addr = await name.resolve()
        # including the TimeoutError from fail_after
        except OSError as e:
            self._log.debug("couldn't look up %s: %r", name, e)
            return
        except Exception:
            self._log.exception("Unhandled exception resolving %s", name)
            return
        for info_hash in info_hashes:
            self.add_candidate(addr, info_hash)
        self._connect(anyio.current_time())

    def _peer_ended(self, peer: Peer, now: float) -> None:
        """
        A connection ended: forget it, say so if it had connected,
        and wait before trying the peer again.
        The only way a connection leaves the swarm, whatever closed it.
        """
        del self.peers[peer.addr]
        if peer.connected_at is not None:
            self._call("disconnected", peer)
        if peer.close_reason is not None and peer.close_reason.ban:
            self.shared.ban(peer.addr, BanReason.MALFORMED_MESSAGE)
        candidate = self._candidates.get(peer.addr)
        if candidate is None:
            return
        if peer.close_reason is CloseReason.OUT_OF_RESOURCES:
            # not the peer's fault, but trying it again at once would fail the same way
            candidate.retry_at = now + self.config.swarm.retry
        elif not peer.penalize:
            return
        elif peer.received:
            candidate.failures = 0
            candidate.retry_at = now + self.config.swarm.retry
        else:
            candidate.failures += 1
            candidate.retry_at = now + self.config.swarm.backoff * 2**candidate.failures
            if candidate.failures > self.config.swarm.max_failures:
                del self._candidates[peer.addr]

    def _ready_candidates(self, now: float) -> list[tuple[Addr, bytes]]:
        """
        Candidates whose wait after their last connection is over, fewest failures first,
        then in the order they were found, and the info hash to use with each
        """
        ready = sorted(
            ((addr, c) for addr, c in self._candidates.items() if c.retry_at <= now),
            key=lambda ready: ready[1].failures,
        )
        connect = []
        for addr, c in ready:
            # if a peer is in both swarms and fails on one hash, try the other next time
            connect.append((addr, c.info_hashes[c.failures % len(c.info_hashes)]))
        return connect

    def _should_connect(self, addr: Addr, *, incoming: bool) -> bool:
        """
        Whether to have a connection with a peer.

        Considers:
        - if we want any pieces
        - the per-torrent connection limits
        - per-IP connection limits
        - whether we are already connected to this address
        - whether the IP is banned.

        For outgoing connections, we use the client connection limiter as a queue,
        so we ignore the connection limiter when considering if we should connect.
        An incoming one is open already, so it needs a place now,
        and shouldn't hold an idle connection while it waits.
        So if incoming is ``True``, then we only should only promote the currently-open
        handshaking connection to a peer connection if we have room for it,
        otherwise we should drop it.
        """
        limit = self.config.peers.connections
        return (
            self._tg is not None
            and self.picker.n_wanted > 0
            and (limit.torrent is None or len(self.peers) < limit.torrent)
            and (limit.ip is None or sum(a.ip == addr.ip for a in self.peers) < limit.ip)
            and (not incoming or self.shared.connections.available_tokens > 0)
            and addr not in self.peers
            and not self.shared.is_banned(addr)
        )

    def _start_peer(self, peer: Peer) -> None:
        assert self._tg is not None
        peer.add_callback("message", self._handle_message)
        peer.add_callback("released", self._released)
        peer.add_callback("connected", self._peer_connected)
        self._tg.start_soon(self._run_peer, peer)
        # only once its task exists, which always starts, even if it's canceled first,
        # so the task's finally always forgets it
        self.peers[peer.addr] = peer

    async def _run_peer(self, peer: Peer) -> None:
        """Run a connection to a peer until it closes, then connect to another one"""
        try:
            await peer.run()
        except Exception:
            # run is self-closing, so we don't need to handle its cleanup here
            self._log.exception("Unhandled exception connecting to %s", peer.addr)
        finally:
            # the cleanup we do is at the swarm level: bookkeeping on bans, etc.
            self._peer_ended(peer, anyio.current_time())
        # not reached when we're stopping, since run raises the cancellation
        self._connect(anyio.current_time())

    # --- callbacks ---

    def _opened(self, pieces: list[PieceIndex]) -> None:
        """
        Pieces are open to fetch, because they were just wanted or failed their check:
        tell the peers that have any of them we're interested, ask peers for blocks, and connect.
        A failed piece makes room for another to start, so every peer is asked.
        """
        opened = Bitfield.from_pieces(self.n_pieces, pieces)
        for peer in self.peers.values():
            if opened.intersects(peer.has):
                peer.set_interested(True)
        for peer in self.peers.values():
            self._fill(peer)
        self._connect(anyio.current_time())

    def _had(self, pieces: list[PieceIndex]) -> None:
        """Pieces passed, making room for others to start, so ask every peer for blocks"""
        for peer in self.peers.values():
            self._fill(peer)
        self._give_up_connections()

    def _banned(self, addr: Addr) -> None:
        self._candidates.pop(addr, None)
        if (peer := self.peers.get(addr)) is not None:
            peer.close(CloseReason.BANNED)

    def _released(self, peer: Peer, blocks: list[Block]) -> None:
        """A peer won't send blocks we asked it for, so ask the other peers"""
        self.picker.release_blocks(blocks)
        for other in self.peers.values():
            self._fill(other)

    def _peer_connected(self, peer: Peer) -> None:
        self._call("connected", peer)

    def _handle_message(self, peer: Peer, msg: PeerMessage) -> None:
        """Handle a message from a peer. A piece this completes goes on the queue to be checked."""
        match msg:
            case Unchoke():
                self._fill(peer)
            case Have(index=index):
                if self.picker.is_wanted(index):
                    peer.set_interested(True)
                self._fill(peer)
            case BitfieldMessage():
                # bit of a code smell here - the peer already got the message,
                # it just can't check for interest because it doesn't hold the piece picker
                # if this keeps getting tangled the peers might need the piece picker.
                peer.set_interested(self.picker.peer_has_wanted_pieces(peer.has))
            case Piece(index=index, begin=begin, block=data):
                self._downloaded += len(data)
                self._call("block", Block(index, begin, len(data)), data, peer.addr)
                self._fill(peer)

    def _fill(self, peer: Peer) -> None:
        """Request blocks until the peer's pipeline is full or it has nothing we want"""
        if peer.choked or not peer.interested or peer.closed:
            return
        while len(peer.requests) < self.config.peers.pipeline_depth:
            block = self.picker.pick(peer.has)
            if block is None:
                if not peer.requests:
                    peer.set_interested(self.picker.peer_has_wanted_pieces(peer.has))
                return
            peer.send(Request(*block))

    # --- trackers ---

    async def _announce_loop(self, url: str, info_hash: bytes) -> None:
        """
        Announce to a tracker every so often while anything is wanted.
        While nothing is wanted, just sleep.
        Then apply any tracker backoffs, and announce that thing.
        If we stop wanting more pieces, also sends a 'stopped' message to the tracker
        """
        while True:
            await self.picker.wait_for_wanted()
            # another torrent might have found the tracker down while we waited
            await anyio.sleep_until(self.shared.tracker_ready_at(url))
            try:
                next_at = await self._announce(url, info_hash)
            except Exception:
                self._log.exception("Unhandled exception when announcing to %s", url)
                self.shared.announced(url, anyio.current_time(), answered=False)
                next_at = self.shared.tracker_ready_at(url)
            await anyio.sleep_until(next_at)
            if not self.picker.n_wanted and (url, info_hash) in self.announced:
                await self._announce_stopped(url, info_hash)

    async def _announce(self, url: str, info_hash: bytes) -> float:
        """
        Announce to a tracker, saying we started if it doesn't know about us yet,
        and return when to announce to it again
        """
        started = (url, info_hash) in self.announced
        event = AnnounceEvent.NONE if started else AnnounceEvent.STARTED
        request = self._announce_request(info_hash, event)
        try:
            async with self.shared.announces:
                response = await announce(url, request, http=self.shared.http, config=self.config)
        except TrackerRefused as e:
            self._log.info("%s refused %s: %r", url, info_hash.hex(), str(e))
            now = anyio.current_time()
            self.shared.announced(url, now)
            return now + self.config.trackers.announce_retry
        except TrackerError as e:
            self._log.info("announce to %s failed: %s", url, e)
            self.shared.announced(url, anyio.current_time(), answered=False)
            return self.shared.tracker_ready_at(url)
        now = anyio.current_time()
        self.shared.announced(url, now)
        self._log.info("%s gave %d peers for %s", url, len(response.peers), info_hash.hex())
        self.announced.add((url, info_hash))
        async with anyio.create_task_group() as tg:
            for addr in response.peers:
                if isinstance(addr, DomainAddr):
                    tg.start_soon(self._resolve_candidate, addr, [info_hash])
                    continue
                self.add_candidate(addr, info_hash)
            self._connect(now)
        if response.interval is None:
            return now + self.config.trackers.announce_retry
        return now + min(
            max(response.interval, self.config.trackers.min_interval),
            self.config.trackers.max_interval,
        )

    async def _announce_stopped(self, url: str, info_hash: bytes) -> None:
        request = self._announce_request(info_hash, AnnounceEvent.STOPPED)
        try:
            async with self.shared.announces:
                await announce(url, request, http=self.shared.http, config=self.config)
        except TrackerError as e:
            self._log.debug(
                "Handled error while attempting to announce to %s we stopped: %r", url, e
            )
        except Exception:
            self._log.exception("Unhandled exception announcing we have stopped to %s", url)
        self.announced.discard((url, info_hash))

    def _announce_request(self, info_hash: bytes, event: AnnounceEvent) -> AnnounceRequest:
        left = (self.n_pieces - self.picker.have.count()) * self.piece_length
        return AnnounceRequest(
            info_hash=info_hash,
            peer_id=self.shared.peer_id,
            port=self.shared.port,
            downloaded=self._downloaded,
            left=max(left, 0),
            event=event,
            numwant=self.config.trackers.numwant,
        )

    def _checked_trackers(self, tiers: list[list[str]]) -> list[str]:
        trackers = []
        for url in dict.fromkeys(url for tier in tiers for url in tier):
            try:
                check_url(url)
            except TrackerError as e:
                self._log.info("skipping tracker %r: %s", url, e)
            else:
                trackers.append(url)
        return trackers
