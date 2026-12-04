"""One torrent: asking for pieces, and checking and storing pieces as they arrive"""

from __future__ import annotations

import functools
import hashlib
import math
import os
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from enum import StrEnum, auto
from pathlib import Path
from typing import Any, Never

import anyio
from anyio.abc import TaskStatus
from anyio.streams.buffered import BufferedByteStream
from anyio.streams.memory import MemoryObjectSendStream
from torrent_models import Torrent

from btmc.exceptions import PieceMissing, TorrentErrored, TorrentStopped
from btmc.logging import init_logger
from btmc.protocol.events import Event, Stateful
from btmc.protocol.messages import Bitfield, Handshake
from btmc.protocol.peer_picker import PeerPicker
from btmc.protocol.picker import PiecePicker
from btmc.protocol.shared import BanReason, Shared
from btmc.protocol.swarm import Swarm
from btmc.storage import PieceStore
from btmc.types import Addr, AnyAddr, Block, BlockOffset, PieceIndex
from btmc.utils import torrent_name


class TorrentState(StrEnum):
    """What a torrent is doing"""

    CHECKING = auto()
    """Checking the data already on disk, since there's no resume file"""
    RUNNING = auto()
    """Fetching whatever is wanted"""
    STOPPING = auto()
    """
    Stopping, with :meth:`.TorrentHandle.stop`, by its client stopping, or because something
    went wrong: connections are closed, whoever was waiting for pieces has been told,
    and trackers are being told
    """
    STOPPED = auto()
    """Not running: not started yet, or stopped with :meth:`.TorrentHandle.stop` or by its client"""
    ERRORED = auto()
    """Stopped because something went wrong, which is in :attr:`.TorrentHandle._error`"""


class TorrentHandle(Stateful[TorrentState, Never]):
    """
    One torrent being fetched.

    Its :class:`.PiecePicker` keeps the state of every piece: which are wanted, and which
    we have. Its :class:`.Swarm` fetches the wanted pieces from peers, connecting to the ones
    its :class:`.PeerPicker` picks. The torrent keeps
    the blocks that arrive until their piece is complete, checks the piece against its hash,
    and writes the good ones to its :class:`.PieceStore`. When a piece fails,
    its :class:`.SmartBan` works out who sent bad data, and they're banned.

    Which pieces we have is saved in a resume file in :attr:`.PathConfig.state_dir`,
    one for each directory the torrent is fetched into.
    If there's no resume file, whatever is already on disk, like files from another client,
    is checked before anything is fetched.

    Whatever goes wrong while it runs, like a disk that's full, stops it:
    its :attr:`.state` ends up :attr:`.TorrentState.ERRORED`, and :meth:`.run`, and whoever is
    waiting for pieces, raise a :class:`.TorrentErrored` saying what went wrong.
    Callbacks added for a state with :meth:`.add_callback` are called with the torrent
    when it enters that state.

    Args:
        torrent: the torrent
        root: download directory. Files go where a regular client would put them.
        shared: what this torrent shares with the client's other torrents
        trackers: tracker tiers to use instead of the torrent's own
        known_peers: peers to connect to without asking a tracker
    """

    def __init__(
        self,
        torrent: Torrent[Any],
        root: Path,
        shared: Shared,
        *,
        trackers: list[list[str]] | None = None,
        known_peers: Sequence[AnyAddr] = (),
    ):
        self.torrent = torrent
        self.layout = torrent.layout
        self.n_pieces = self.layout.n_pieces
        self.name = torrent_name(torrent)
        self.shared = shared
        self._log = init_logger("protocol.torrent", shared.config, self.name)
        super().__init__(TorrentState.STOPPED)
        root_key = hashlib.sha256(os.fsencode(root.resolve())).hexdigest()[:16]
        resume_path = shared.config.paths.state_dir / "resume" / self.name / f"{root_key}.have"
        self.store = PieceStore(root, self.n_pieces, resume_path, shared.files)
        self.smart_ban = SmartBan()
        self._blocks: dict[PieceIndex, dict[BlockOffset, tuple[bytes, Addr]]] = {}
        """The blocks of pieces being downloaded or waiting to be checked, and who sent them"""

        self._error: Exception | None = None
        """What went wrong, which makes it :attr:`.TorrentState.ERRORED` once it's stopped"""
        self._run_scope = anyio.CancelScope()
        self.picker = PiecePicker(self.layout, shared.config, self.store.load_have())
        self.peer_picker = PeerPicker(torrent, shared)
        self.swarm = Swarm(
            torrent,
            self.picker,
            self.peer_picker,
            shared,
            trackers=trackers,
            known_peers=known_peers,
        )
        self.swarm.add_callback(Event.BLOCK, self._block_arrived)
        self.info_hashes = self.swarm.info_hashes

        self.downloaded = 0
        self.hash_failures = 0

    # ---- fetching ----

    def want(self, pieces: Iterable[PieceIndex] | None = None) -> None:
        """
        Fetch pieces, in the order given, after the ones wanted already, or all of them by default.
        Raises IndexError for any not in the torrent.
        """
        self.picker.want(pieces if pieces is not None else range(self.n_pieces))

    @property
    def have(self) -> Bitfield:
        """A copy of the pieces that are checked and written"""
        return Bitfield(self.n_pieces, bytes(self.picker.have.bits))

    async def fetch(
        self, pieces: Iterable[PieceIndex] | None = None, *, timeout: float | None = None
    ) -> None:
        """
        Fetch pieces, or all of them by default, returning once they're all checked and written.
        Raises TimeoutError if they aren't within ``timeout`` seconds.
        A caller that stops waiting, or times out, doesn't stop them being fetched.
        If the torrent stops first, raises :class:`.TorrentStopped` if it was stopped,
        and :class:`.TorrentErrored` if something went wrong.
        """
        try:
            with anyio.fail_after(timeout):
                await self.picker.wait(pieces if pieces is not None else range(self.n_pieces))
        except PieceMissing as e:
            # run() sets the error and the state before it closes the picker
            if self._error is not None:
                raise TorrentErrored(
                    f"something went wrong with {self.name}: {self._error!r}"
                ) from self._error
            if self.state in (TorrentState.STOPPING, TorrentState.STOPPED):
                raise TorrentStopped(f"{self.name} was stopped before the pieces arrived") from None
            raise TorrentErrored(f"something went wrong with {self.name}: {e!r}") from e

    async def read(self, path: str, start: int, end: int) -> bytes:
        """Bytes [start, end) of a file in the torrent, fetching whatever pieces hold them"""
        file = self.layout.file(path)
        end = min(end, file.length)
        pieces = self.layout.byte_range_pieces(path, start, end)
        await self.fetch(piece.piece_idx for piece in pieces)
        return await self.store.read(file.download_path, start, end)

    async def fetch_file(self, path: str) -> Path:
        """
        Fetch every piece of a file in the torrent, and return where it is on disk.
        Empty files have no pieces, so they're never written, and might not be there.
        """
        file = self.layout.file(path)
        pieces = self.layout.byte_range_pieces(path, 0, file.length)
        await self.fetch(piece.piece_idx for piece in pieces)
        return self.store.path(file.download_path)

    # ---- running ----

    async def run(self) -> None:
        """
        Check what's on disk if there's no resume file, then fetch what's wanted until stopped.
        """
        # whichever torrent bans a peer, ours forgets it
        self.shared.add_callback(Event.BAN, self.peer_picker.banned)
        try:
            with self._run_scope:
                # FIXME: lazy checking - this should be smarter, recheck when we need to
                # this formulation is a little awkward and unclearly written but works for now.
                # clean up in a general checking refactor
                if self.store.load_have() is None:
                    self._set_state(TorrentState.CHECKING)
                    await self._check_disk()
                async with anyio.create_task_group() as tg:
                    await tg.start(self._check_loop)
                    # whoever's waiting for it to run wakes up once the swarm is running too
                    self._set_state(TorrentState.RUNNING)
                    await self.swarm.run()
                    # swarm.run returns when it is closed,
                    # and since we can't run without the swarm,
                    # we force the rest of the tasks closed
                    tg.cancel_scope.cancel()
        except Exception as e:
            self._error = e
        finally:
            self._set_state(TorrentState.STOPPING)
            self.shared.remove_callback(Event.BAN, self.peer_picker.banned)
            self.picker.close()
            await self.swarm.stop()
            self._set_state(TorrentState.STOPPED if self._error is None else TorrentState.ERRORED)

        if self._error is not None:
            raise TorrentErrored(
                f"something went wrong with {self.name}: {self._error!r}"
            ) from self._error

    async def stop(self) -> None:
        """
        Stop, and return once it has, see :meth:`.run`.
        Does nothing if it's stopped already.
        """
        self._run_scope.cancel()
        await self.wait_state(TorrentState.STOPPED, TorrentState.ERRORED)

    def accept_connection(
        self, connection: BufferedByteStream, addr: Addr, handshake: Handshake
    ) -> bool:
        """See :meth:`.Swarm.accept_connection`"""
        return self.swarm.accept_connection(connection, addr, handshake)

    # ---- checking pieces ----

    async def _check_disk(self) -> None:
        """
        Check whatever data is on disk already, and start the resume file
        with the pieces that pass. Only written once every piece has been looked at,
        so a check that's cut short starts again next time.
        """
        paths = [f.download_path for f in self.torrent.files]
        if self.store.any_exist(paths):
            self._log.info("no resume file, checking the data already on disk")
            for index in range(self.n_pieces):
                piece_range = self.layout.piece_range(index)
                blocks = await self.store.read_piece(piece_range)
                if blocks is not None and await anyio.to_thread.run_sync(
                    piece_range.validate_data, blocks, limiter=self.shared.hashing
                ):
                    self.picker.found([index])
            self._log.info("found %d of %d pieces on disk", self.picker.have.count(), self.n_pieces)
        await self.store.create_resume(self.have)

    def _block_arrived(self, block: Block, data: bytes, sender: Addr) -> None:
        if self.picker.received(block):
            self._blocks.setdefault(block.piece, {})[block.begin] = (data, sender)

    @staticmethod
    def _queue_check(
        to_check: MemoryObjectSendStream[PieceIndex], pieces: list[PieceIndex]
    ) -> None:
        # this runs before the piece's last block is stored,
        # but the check loop only gets to it afterwards, in its own task
        for index in pieces:
            to_check.send_nowait(index)

    async def _check_loop(
        self, *, task_status: TaskStatus[None] = anyio.TASK_STATUS_IGNORED
    ) -> None:
        """
        Check complete pieces as they come, as many at once as the client's hashing allows
        """
        to_check, checks = anyio.create_memory_object_stream[PieceIndex](math.inf)
        queue_check = functools.partial(self._queue_check, to_check)
        self.picker.add_callback(Event.PIECES_ARRIVED, queue_check)
        try:
            with to_check, checks:
                # delay the caller returning until we have the event streams created and registered
                task_status.started()
                async with anyio.create_task_group() as tg:
                    async for index in checks:
                        piece = ReceivedPiece(index, self._blocks.pop(index, {}))
                        tg.start_soon(self._check, piece)
        finally:
            self.picker.remove_callback(Event.PIECES_ARRIVED, queue_check)

    async def _check(self, piece: ReceivedPiece) -> None:
        """Check a complete piece against its hash, write it if it's good, and record which"""
        piece_range = self.layout.piece_range(piece.index)
        blocks = piece.data()
        ok = await anyio.to_thread.run_sync(
            piece_range.validate_data, blocks, limiter=self.shared.hashing
        )
        if ok:
            # pieces never overlap, so they can be written in any order, at the same time
            await self.store.write(piece_range, blocks)
            # saved before the piece passes, so whoever's waiting for it can rely on it
            await self.store.save_have(piece.index)
        self._verified(piece, ok)

    def _verified(self, piece: ReceivedPiece, ok: bool) -> None:
        """
        Record whether a piece passed its check, banning whoever sent bad data
        before a failed piece is fetched again
        """
        for addr in self.smart_ban.checked(piece, ok):
            self.shared.ban(addr, BanReason.BAD_DATA)
        if ok:
            self.downloaded += sum(len(block) for block in piece.data())
            self.picker.passed(piece.index)
        else:
            self.hash_failures += 1
            self._log.warning("piece %d failed its hash check, from %s", piece.index, piece.senders)
            self.picker.failed(piece.index)


@dataclass
class ReceivedPiece:
    """A piece whose blocks have all arrived, to be checked"""

    index: PieceIndex
    blocks: dict[BlockOffset, tuple[bytes, Addr]]
    """Each block, and who sent it"""

    def data(self) -> list[bytes]:
        """The blocks, in order"""
        return [self.blocks[begin][0] for begin in sorted(self.blocks)]

    @property
    def senders(self) -> set[Addr]:
        return {sender for _, sender in self.blocks.values()}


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
        """Record a piece's hash check, returning the peers to blame"""
        if not ok and len(piece.senders) == 1:
            return piece.senders
        blamed = set()
        for begin, (block, sender) in piece.blocks.items():
            key = Block(piece.index, begin, len(block))
            if ok:
                if sent := self._failed.pop(key, None):
                    digest = hashlib.sha1(block).digest()
                    blamed |= {addr for addr, before in sent.items() if before != digest}
            else:
                digest = hashlib.sha1(block).digest()
                sent = self._failed.setdefault(key, {})
                if sent.get(sender, digest) != digest:
                    blamed.add(sender)
                sent[sender] = digest
        return blamed
