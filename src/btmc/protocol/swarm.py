import math
from collections.abc import Sequence
from enum import StrEnum, auto
from typing import Any, Literal

import anyio
from anyio.abc import TaskGroup
from anyio.streams.buffered import BufferedByteStream
from torrent_models import Torrent

from btmc.exceptions import BadTrackerUrl, TrackerError, TrackerRefused
from btmc.logging import init_logger
from btmc.protocol.events import Event, Stateful
from btmc.protocol.messages import (
    AnnounceEvent,
    AnnounceRequest,
    Bitfield,
    BitfieldMessage,
    Choke,
    Handshake,
    Have,
    PeerMessage,
    Piece,
    Request,
    Unchoke,
)
from btmc.protocol.peer import CloseReason, Peer, PeerState
from btmc.protocol.peer_picker import PeerPicker, PeerSource
from btmc.protocol.piece_picker import PiecePicker
from btmc.protocol.shared import BanReason, Shared
from btmc.protocol.tracker import announce
from btmc.types import Addr, AnyAddr, Block, DomainAddr, PieceIndex, TrackerUrl
from btmc.utils import info_hashes, torrent_name


class SwarmState(StrEnum):
    """Whether a swarm is running"""

    STOPPED = auto()
    """Not running: not started yet, or stopped"""
    RUNNING = auto()
    """Running, so it connects to peers, and takes their connections"""


type SwarmEvent = Literal[
    Event.BLOCK,
    Event.CONNECTED,
    Event.CONNECT_FAILED,
    Event.DISCONNECTED,
    Event.PEERS_FOUND,
]
"""
What callbacks can be added for, apart from states, see :class:`.Event`.
A peer that's :attr:`.Event.DISCONNECTED` or :attr:`.Event.CONNECT_FAILED`
isn't in :attr:`.Swarm.peers` any more.
"""


class Swarm(Stateful[SwarmState, SwarmEvent]):
    """
    Manages the peers of one torrent

    Handles announcing, connecting and creating peers from the listener socket.
    Which peers to connect to is up to its :class:`.PeerPicker`, which hears about peers
    through the swarm's events, like anything else listening.
    Distributes wanted blocks and pieces from the :class:`.PiecePicker`,
    and forwards blocks up to the :class:`.TorrentState` for storage and checking.

    Does resource management, ensuring that checked-out connections
    don't get stuck on inactive peers.

    Treats the v1 and v2 swarms of a hybrid torrent as interchangeable,
    depending on what peers support.

    Its tasks, all in one task group until it's stopped:

    - one per connection, running the peer, which connects, hands each message that arrives
      to :meth:`._handle_message`, and closes itself
    - one per tracker and info hash, announcing while anything is wanted
    - one per known peer given as a host name, looking it up
    - a heartbeat, every :attr:`.SwarmConfig.connect_interval`, for what depends on time:
      retrying peers whose backoff has run out, and giving up connections
      other torrents are waiting for
    - unless :attr:`.SwarmConfig.turnover` is 0, a turnover every
      :attr:`.SwarmConfig.turnover_interval`, dropping the worst peers for better ones,
      see :meth:`._turnover`

    Args:
        torrent: the torrent
        picker: the torrent's pieces
        peer_picker: the torrent's peers, and which to connect to
        shared: what this torrent shares with the client's other torrents
        trackers: tracker tiers to use instead of the torrent's own
        known_peers: peers to connect to without asking a tracker
    """

    def __init__(
        self,
        torrent: Torrent[Any],
        picker: PiecePicker,
        peer_picker: PeerPicker,
        shared: Shared,
        *,
        trackers: list[list[str]] | None = None,
        known_peers: Sequence[AnyAddr] = (),
    ):
        self.picker = picker
        picker.add_callback(Event.PIECES_OPENED, self._opened)
        picker.add_callback(Event.PIECES_HAD, self._had)
        self.shared = shared
        shared.add_callback(Event.BAN, self._banned)

        self.config = shared.config
        self._log = init_logger("protocol.swarm", self.config, torrent_name(torrent))
        super().__init__(SwarmState.STOPPED, SwarmEvent)
        self.peer_picker = peer_picker
        self.add_callback(Event.PEERS_FOUND, peer_picker.found)
        self.add_callback(Event.CONNECTED, peer_picker.connected)
        self.add_callback(Event.CONNECT_FAILED, peer_picker.ended)
        self.add_callback(Event.DISCONNECTED, peer_picker.ended)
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

        self._tg: TaskGroup | None = None
        """Where the peers and announces run, while it's running"""
        self._run_scope = anyio.CancelScope()

    async def run(self) -> None:
        """Run until stopped"""
        try:
            with self._run_scope:
                async with anyio.create_task_group() as self._tg:
                    self._set_state(SwarmState.RUNNING)
                    for url in self.trackers:
                        for info_hash in self.info_hashes:
                            self._tg.start_soon(self._announce_loop, url, info_hash)
                    known = []
                    for addr in self.known_peers:
                        if isinstance(addr, DomainAddr):
                            self._tg.start_soon(
                                self._resolve_candidate, addr, self.info_hashes, PeerSource.KNOWN
                            )
                            continue
                        known.append(addr)
                    if known:
                        for info_hash in self.info_hashes:
                            self._call(Event.PEERS_FOUND, known, info_hash, PeerSource.KNOWN)
                    if self.config.swarm.turnover:
                        self._tg.start_soon(self._turnover_loop)
                    self._connect(anyio.current_time())
                    while True:
                        await anyio.sleep(self.config.swarm.connect_interval)
                        self._heartbeat(anyio.current_time())
        finally:
            self._tg = None
            # the client's other torrents can still ban peers after this one is gone
            self.shared.remove_callback(Event.BAN, self._banned)
            self._set_state(SwarmState.STOPPED)

    async def stop(self) -> None:
        """Close every connection, and tell the trackers we stopped"""
        self._run_scope.cancel()

        # announce stopped after the main run scope is canceled:
        # the picker shuts off first so that waiters from fetch et al. return
        # waiters should not care about us letting trackers know we're stopping.
        with anyio.CancelScope(shield=True):
            await self.wait_state(SwarmState.STOPPED)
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
        # unlike a connection we make, which waits for a place in the client's limit
        # before it connects, this one is open already, so it needs a place now,
        # rather than holding an idle connection while it waits
        if not self._free_places() or self.shared.connections.available_tokens <= 0:
            return False
        now = anyio.current_time()
        peer = Peer.from_incoming(addr, handshake, self.n_pieces, self.shared, now, connection)
        # once the handshake is good, so the peer picker counts only connections that run
        if not self.peer_picker.accept(addr, handshake.info_hash, self.peers):
            return False
        self._start_peer(peer)
        return True

    def _heartbeat(self, now: float) -> None:
        self._give_up_connections()
        self._connect(now)
        # other torrents free room in the memory for pieces without telling us, so look for it,
        # but only once one of our pieces would fit, since refilling every peer isn't cheap
        if self.shared.buffered.limit - self.shared.buffered.held >= self.piece_length:
            for peer in self.peers.values():
                self._fill(peer)

    async def _turnover_loop(self) -> None:
        while True:
            await anyio.sleep(self.config.swarm.turnover_interval)
            try:
                self._turnover(anyio.current_time())
            except Exception:
                self._log.exception("Unhandled exception turning over peers")

    def _turnover(self, now: float) -> None:
        """
        Drop the worst peers for better ones, like libtorrent's peer turnover.
        While the torrent has at least :attr:`.SwarmConfig.turnover_cutoff` of its connections,
        it drops the :attr:`.SwarmConfig.turnover` share of them, at least one,
        of the peers that have been connected for :attr:`.SwarmConfig.turnover_grace`,
        and only as many as there are peers ready to take their places.
        The places they leave are filled once they've closed.
        """
        swarm = self.config.swarm
        limit = self.config.peers.connections.torrent
        if limit is None or len(self.peers) < swarm.turnover_cutoff * limit:
            return
        droppable = []
        for peer in self.peers.values():
            if peer.state is not PeerState.CONNECTED:
                # connecting peers are not eligible to be dropped
                continue
            # shouldn't be possible, but just for safety's sake...
            assert peer.connected_at is not None, "Peer was CONNECTED without a connected_at time"
            if now - peer.connected_at >= swarm.turnover_grace:
                droppable.append(peer)

        n = max(1, int(len(self.peers) * swarm.turnover))
        # we only want to drop as many peers as there are possible replacements for
        n = min(n, len(self.peer_picker.pick(now, self.peers, n)))
        self.peer_picker.update_peers(now, self.peers.values())
        for peer in self.peer_picker.peers_to_drop(droppable, n):
            peer.close(CloseReason.TURNOVER)

    def _connect(self, now: float) -> None:
        """Connect to the best peers that are ready, as many as there are free places"""
        for candidate in self.peer_picker.pick(now, self.peers, self._free_places()):
            self._start_peer(
                Peer(candidate.addr, candidate.info_hash, self.n_pieces, self.shared, now)
            )

    def _give_up_connections(self) -> None:
        """If nothing is wanted and other torrents are waiting for a connection, close ours"""
        if not self.picker.n_wanted and self.shared.connections.statistics().tasks_waiting:
            for peer in self.peers.values():
                peer.close(CloseReason.NEEDED_ELSEWHERE)

    # ---- peers ----

    async def _resolve_candidate(
        self, name: DomainAddr, info_hashes: Sequence[bytes], source: PeerSource
    ) -> None:
        """Look up a peer given by host name, and say we found the address it points to"""
        try:
            async with self.shared.lookups:
                addr = await name.resolve()
        except OSError as e:
            self._log.debug("couldn't look up %s: %r", name, e)
            return
        except Exception:
            self._log.exception("Unhandled exception resolving %s", name)
            return
        for info_hash in info_hashes:
            self._call(Event.PEERS_FOUND, [addr], info_hash, source)
        self._connect(anyio.current_time())

    def _peer_ended(self, peer: Peer) -> None:
        """
        A connection ended: forget it, release its outstanding requests,
        and emit a connection failed/disconnected event.
        """
        del self.peers[peer.addr]
        # FIXME: temporary, until the piece picker tracks outstanding requests itself
        self.picker.release_blocks(peer)
        self.picker.disconnected(peer.addr)
        for other in self.peers.values():
            self._fill(other)
        if peer.connected_at is None:
            self._call(Event.CONNECT_FAILED, peer)
        else:
            self._call(Event.DISCONNECTED, peer)

    def _free_places(self) -> float:
        """
        How many more connections we want: none unless we're running and want pieces,
        and otherwise as many as the torrent's limit has room for, which might be unlimited
        """
        if self.state is not SwarmState.RUNNING or not self.picker.n_wanted:
            return 0
        limit = self.config.peers.connections.torrent
        return math.inf if limit is None else max(limit - len(self.peers), 0)

    def _start_peer(self, peer: Peer) -> None:
        assert self._tg is not None
        peer.add_callback(Event.MESSAGE, self._handle_message)
        peer.add_callback(PeerState.CONNECTED, self._peer_connected)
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
            self._peer_ended(peer)
        # not reached when we're stopping, since run raises the cancellation
        self._connect(anyio.current_time())

    # --- callbacks ---

    def _opened(self, pieces: list[PieceIndex]) -> None:
        """
        Pieces are open to fetch, because they were just wanted, failed their check,
        or were left half fetched by a peer on parole:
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
        """
        Pieces passed, so stop being interested in peers with nothing else we want,
        even ones choking us, like libtorrent. They made room for others to start,
        so ask every peer for blocks.
        """
        for peer in self.peers.values():
            peer.set_interested(self.picker.peer_has_wanted_pieces(peer.has))
            self._fill(peer)
        self._give_up_connections()

    def _banned(self, addr: Addr, reason: BanReason) -> None:
        if (peer := self.peers.get(addr)) is not None:
            peer.close(CloseReason.BANNED)

    def _peer_connected(self, peer: Peer) -> None:
        assert peer.remote_peer_id is not None, "peer CONNECTED without setting a peer ID"
        # we only know the peer ID after it connects,
        # so this filtering for duplicates looks like it comes late,
        # but this is the first place we can do it.
        for other in self.peers.values():
            if (
                other is peer
                or other.state is PeerState.STOPPING
                or other.remote_peer_id != peer.remote_peer_id
            ):
                continue
            # Like libtorrent, the one kept is the one started by
            # whichever end has the greater peer id, so both ends close the same one
            keep_outgoing = self.shared.peer_id > peer.remote_peer_id
            if peer.outgoing == keep_outgoing:
                other.close(CloseReason.DUPLICATE)
            else:
                peer.close(CloseReason.DUPLICATE)
                return
        self._call(Event.CONNECTED, peer)

    def _handle_message(self, peer: Peer, msg: PeerMessage) -> None:
        """Handle a message from a peer. A piece this completes goes on the queue to be checked."""
        match msg:
            case Choke():
                self.peer_picker.choke_message(peer, anyio.current_time())
                self.picker.release_blocks(peer)
                for other in self.peers.values():
                    self._fill(other)
            case Unchoke():
                self.peer_picker.choke_message(peer, anyio.current_time())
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
                self._call(Event.BLOCK, Block(index, begin, len(data)), data, peer.addr)
                self._fill(peer)

    def _fill(self, peer: Peer) -> None:
        """Request blocks until the peer's pipeline is full or it has nothing we want"""
        if peer.choked or not peer.interested or peer.state is not PeerState.CONNECTED:
            return
        while len(peer.requests) < self.config.peers.pipeline_depth:
            block = self.picker.pick(peer.has, peer.addr)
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
            found = []
            for addr in response.peers:
                if isinstance(addr, DomainAddr):
                    tg.start_soon(self._resolve_candidate, addr, [info_hash], PeerSource.TRACKER)
                    continue
                found.append(addr)
            if found:
                self._call(Event.PEERS_FOUND, found, info_hash, PeerSource.TRACKER)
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
                TrackerUrl.parse(url)
            except BadTrackerUrl as e:
                self._log.info("skipping tracker %r: %s", url, e)
            else:
                trackers.append(url)
        return trackers
