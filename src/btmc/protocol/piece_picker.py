"""The state of every piece of a torrent, and choosing which block to ask a peer for"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field
from enum import Enum
from typing import TYPE_CHECKING, Any, Literal, Never

import anyio
from torrent_models.layout import FileLayout
from torrent_models.types.v2 import BLOCK_SIZE

from btmc.config import Config
from btmc.exceptions import PieceMissing
from btmc.logging import init_logger
from btmc.protocol.events import CallbackMixin, Event
from btmc.protocol.messages import Bitfield
from btmc.types import Addr, Block, BlockLength, BlockOffset, PieceIndex

if TYPE_CHECKING:
    from btmc.protocol.peer import Peer
    from btmc.protocol.shared import ByteLimit

DEFAULT_PRIORITY = 1

type PickerEvent = Literal[
    Event.PIECES_OPENED, Event.PIECES_STARTED, Event.PIECES_ARRIVED, Event.PIECES_HAD
]
"""What callbacks can be added for, see :class:`.Event`"""


class PieceState(Enum):
    UNWANTED = "unwanted"
    """Not had, and nobody has asked for it"""
    OPEN = "open"
    """Wanted, and waiting to be started"""
    DOWNLOADING = "downloading"
    """Some of its blocks have been asked for"""
    CHECKING = "checking"
    """All of its blocks have arrived, and it's waiting for its hash check"""
    HAVE = "have"
    """Checked and written"""


@dataclass
class _WantedPiece:
    """
    A wanted piece we don't have yet.
    Private representation of a piece that does not store any piece data!
    """

    priority: int
    state: PieceState = PieceState.OPEN
    size: int = 0
    """Once it's started, its bytes without the padfiles at its end, held in memory"""
    blocks: dict[BlockOffset, BlockLength] = field(default_factory=dict)
    """Once it's started"""
    unrequested: dict[BlockOffset, None] = field(default_factory=dict)
    """Blocks nobody has been asked for, in order"""
    received: set[BlockOffset] = field(default_factory=set)


class PiecePicker(CallbackMixin[Never, PickerEvent]):
    """
    The state of every piece of a torrent.

    Liaises between the TorrentHandle and Swarm to coordinate which pieces to download.

    A piece that hasn't been requested is not represented (implicitly has `UNWANTED` state).
    A piece that has been requested is added to `_wanted` with a Wanted piece state
    When a piece is finished, it is removed from `_wanted` and put in `have`

    Once wanted, a piece stays wanted. Pieces are started in the order they were
    first wanted, and the ones started are finished before new ones are started.
    A piece that fails its hash check keeps its place.

    A piece's blocks are held in memory from when it starts until it's checked and written,
    and every torrent shares that memory, ``buffered``: a piece counts in full from when
    it starts, and no piece starts that wouldn't fit. It's freed when the piece passes, fails,
    is fetched again from the start (see :meth:`.disconnected`), or the picker closes.
    Nobody is told when room frees: callers ask for blocks again, like when a piece is had
    or opened, and other torrents find the room when they next ask.

    Each block is asked of one peer at a time, and goes back up for grabs
    when it's released with :meth:`.release_blocks`, like when that peer chokes us
    or goes away.

    Padfiles at the end of a piece are all zeros, so they're never asked for (BEP 47),
    and a piece that's all padding is marked as "had" from the start, like libtorrent.

    Callbacks added with :meth:`.add_callback` are called with the pieces that just entered
    a state, see :data:`.PickerEvent`. Pieces wanted together come in one call,
    in the order they were wanted.

    Parole: the :class:`.PeerPicker` decides who's on parole, and says so with
    :meth:`.paroled` and :meth:`.parole_ended`. A peer on parole fetches one piece at a time,
    alone: nobody else is asked for its blocks, and the peer starts no other piece
    until its parole ends or the piece fails. If it chokes us, the piece waits for it,
    and if it leaves, the piece is fetched again from the start, see :meth:`.disconnected`.

    Args:
        layout: the torrent's pieces and files
        config: settings
        buffered: the memory for pieces, shared with the client's other torrents,
            see :attr:`.Shared.buffered`
        have: the pieces we have already
    """

    def __init__(
        self,
        layout: FileLayout[Any],
        config: Config,
        buffered: ByteLimit,
        have: Bitfield | None = None,
    ):
        self._log = init_logger("protocol.piece_picker", config)
        super().__init__(PickerEvent)
        self.n_pieces = layout.n_pieces
        self._layout = layout
        self._buffered = buffered
        self.have = Bitfield(self.n_pieces) if have is None else have
        """Pieces that passed their hash check and were written"""
        self._wanted: dict[PieceIndex, _WantedPiece] = {}
        """Wanted pieces we don't have yet, in the order they were first wanted"""
        self._wanted_bitfield = Bitfield(self.n_pieces)
        """The same pieces as a bitfield, to compare with peers' quickly"""
        self._done: dict[PieceIndex, anyio.Event] = {}
        """Set when the piece passes, for anyone waiting for it"""
        self._has_wanted = anyio.Event()
        """Set while anything is wanted, and replaced with a new one when nothing is"""
        self._closed = False
        self._parole_pieces: dict[Addr, PieceIndex | None] = {}
        """
        Peers on parole mapped to the piece they've been assigned,
        or None if on parole but unassigned.
        """

        # mark pieces that are all padding as already done
        for index in range(self.n_pieces):
            piece_range = layout.piece_range(index)
            if piece_range.padding == piece_range.size:
                self.have.add(index)

    @property
    def n_wanted(self) -> int:
        """The number of wanted pieces we don't have yet"""
        return len(self._wanted)

    def piece_state(self, index: PieceIndex) -> PieceState:
        if index in self.have:
            return PieceState.HAVE
        if (piece := self._wanted.get(index)) is not None:
            return piece.state
        return PieceState.UNWANTED

    # ---- wanting and waiting ----

    def want(self, pieces: Iterable[PieceIndex]) -> None:
        """
        Mark the pieces as wanted.

        Raises IndexError for any not in the torrent, without wanting any of them.
        """
        pieces = list(pieces)
        for index in pieces:
            if not 0 <= index < self.n_pieces:
                raise IndexError(f"piece {index} out of range, torrent has {self.n_pieces} pieces")
        new: list[PieceIndex] = []
        for index in pieces:
            if index not in self.have and index not in self._wanted:
                self._wanted[index] = _WantedPiece(DEFAULT_PRIORITY)
                self._wanted_bitfield.add(index)
                new.append(index)
        if new:
            self._has_wanted.set()
            self._call(Event.PIECES_OPENED, new)

    async def wait_for_wanted(self) -> None:
        """Return once anything is wanted, right away if something is already"""
        await self._has_wanted.wait()

    def is_wanted(self, index: PieceIndex) -> bool:
        """Whether the piece is wanted and we don't have it yet"""
        return index in self._wanted

    def peer_has_wanted_pieces(self, has: Bitfield) -> bool:
        """Whether a peer with these pieces has any we want"""
        return self._wanted_bitfield.intersects(has)

    async def wait(self, pieces: Iterable[PieceIndex]) -> None:
        """
        Want the pieces, and return once we have all of them.
        Stopping waiting doesn't stop them being wanted.
        Raises PieceMissing if the wait ends without one, which happens when the picker is closed.
        """
        pieces = list(pieces)
        self.want(pieces)
        for index in pieces:
            if index in self.have:
                continue
            if not self._closed:
                await self._done.setdefault(index, anyio.Event()).wait()
            if index not in self.have:
                raise PieceMissing(f"the picker returned before piece {index} was present")

    def close(self) -> None:
        """
        Stop, so everything waiting, now and later, raises PieceMissing,
        and the memory of the pieces being fetched or checked is freed
        """
        self._closed = True
        for event in self._done.values():
            event.set()
        self._done.clear()
        freed = 0
        for piece in self._wanted.values():
            if piece.state in (PieceState.DOWNLOADING, PieceState.CHECKING):
                piece.state = PieceState.OPEN
                freed += piece.size
        if freed:
            self._buffered.release(freed)

    # ---- checking ----

    def passed(self, index: PieceIndex) -> None:
        """
        A piece passed its hash check and was written, so we have it: one we fetched,
        or one whose data was on disk already, wanted or not.
        Raises ValueError if we have it already, or some of its blocks are being fetched.
        """
        if index in self.have:
            raise ValueError(f"piece {index} passed already")
        piece = self._wanted.get(index)
        freed = 0
        if piece is not None:
            if piece.state is PieceState.DOWNLOADING:
                raise ValueError(f"piece {index} is being fetched, so it can't have passed")
            if piece.state is PieceState.CHECKING:
                freed = piece.size
            del self._wanted[index]
            self._wanted_bitfield.discard(index)
            # nothing is wanted any more, so reset the event to wait for the next want
            if not self._wanted:
                self._has_wanted = anyio.Event()
        self.have.add(index)
        if (event := self._done.pop(index, None)) is not None:
            event.set()
        if freed:
            self._buffered.release(freed)
        self._call(Event.PIECES_HAD, [index])

    def failed(self, index: PieceIndex) -> None:
        """
        A piece failed its hash check, so fetch it again.
        Raises ValueError if it isn't waiting for its check.
        """
        piece = self._wanted.get(index)
        if piece is None or piece.state is not PieceState.CHECKING:
            raise ValueError(f"piece {index} isn't waiting for its hash check")
        piece.state = PieceState.OPEN
        self._buffered.release(piece.size)
        self._call(Event.PIECES_OPENED, [index])

    # ---- parole ----

    def paroled(self, addrs: list[Addr]) -> None:
        """Peers were put on parole, so they fetch whole pieces alone"""
        for addr in addrs:
            self._parole_pieces.setdefault(addr, None)

    def parole_ended(self, addrs: list[Addr]) -> None:
        """Peers came off parole, so their pieces are open to anyone"""
        for addr in addrs:
            self._parole_pieces.pop(addr, None)

    # ---- blocks ----

    def pick(self, has: Bitfield, addr: Addr) -> Block | None:
        """
        The next block to ask the peer at ``addr`` for, if it has any we want.
        A peer on parole only fetches whole pieces alone, see the class's docs.
        A new piece only starts if there's room for it in memory, see the class's docs,
        but pieces already started still give out blocks.
        Raises RuntimeError once it's closed, since nothing should still be fetching then.
        """
        if self._closed:
            raise RuntimeError("the piece picker is closed")
        # handle parole - take a block from our assigned piece if possible
        on_parole = addr in self._parole_pieces
        if (own := self._parole_pieces.get(addr)) is not None:
            own_piece = self._wanted.get(own)
            if own_piece is None or own_piece.state is not PieceState.DOWNLOADING:
                # its piece is waiting for its check, passed it or failed it, so nothing more
                # until its parole ends or it's banned
                return None
            return self._take(own, own_piece) if own_piece.unrequested else None

        owned = set(self._parole_pieces.values())
        first_open: tuple[PieceIndex, _WantedPiece] | None = None
        for index, piece in self._wanted.items():
            match piece.state:
                case PieceState.DOWNLOADING if (
                    not on_parole and index not in owned and index in has and piece.unrequested
                ):
                    return self._take(index, piece)
                case PieceState.OPEN if first_open is None and index in has and index not in owned:
                    first_open = (index, piece)

        if first_open is None:
            return None
        # no currently downloading piece was found, so start a new piece, if it fits
        index, piece = first_open
        piece_range = self._layout.piece_range(index)
        size = piece_range.size - piece_range.padding
        if not self._buffered.reserve(size):
            return None
        self._start(index, piece, size)
        if on_parole:
            self._parole_pieces[addr] = index
        return self._take(index, piece)

    def _start(self, index: PieceIndex, piece: _WantedPiece, size: int) -> None:
        """
        Split a piece into the blocks to ask for, its ``size`` bytes without the padfiles
        at its end
        """
        piece.size = size
        piece.blocks = {b: min(BLOCK_SIZE, size - b) for b in range(0, size, BLOCK_SIZE)}
        piece.unrequested = dict.fromkeys(piece.blocks)
        piece.received = set()
        piece.state = PieceState.DOWNLOADING
        self._call(Event.PIECES_STARTED, [index])

    @staticmethod
    def _take(index: PieceIndex, piece: _WantedPiece) -> Block:
        begin = next(iter(piece.unrequested))
        del piece.unrequested[begin]
        return Block(index, begin, piece.blocks[begin])

    def received(self, block: Block) -> bool:
        """
        A block arrived. False if it isn't one we're waiting for: the wrong size,
        or here already. The piece is checking once its last block arrives.
        """
        piece = self._wanted.get(block.piece)
        if (
            piece is None
            or piece.state is not PieceState.DOWNLOADING
            or block.begin in piece.received
            or piece.blocks.get(block.begin) != block.length
        ):
            return False
        piece.received.add(block.begin)
        piece.unrequested.pop(block.begin, None)
        if len(piece.received) == len(piece.blocks):
            piece.state = PieceState.CHECKING
            self._call(Event.PIECES_ARRIVED, [block.piece])
        return True

    def release_blocks(self, peer: Peer) -> None:
        """Put blocks back up for grabs"""
        for block in sorted(peer.requests):
            piece = self._wanted.get(block.piece)
            if (
                piece is not None
                and piece.state is PieceState.DOWNLOADING
                and block.begin not in piece.received
            ):
                piece.unrequested[block.begin] = None

    def disconnected(self, addr: Addr) -> None:
        """
        A peer's connection ended. If it was on parole and partway through the piece it was
        fetching alone, that piece is fetched again from the start, by anyone,
        so what it sent isn't mixed with what others send.
        """
        # FIXME: temporary. Revisit once the piece picker tracks outstanding requests itself,
        # along with how a choke and a peer leaving give blocks back.
        if (index := self._parole_pieces.get(addr)) is None:
            return
        # it stays on parole, without a piece, until it starts another
        self._parole_pieces[addr] = None
        piece = self._wanted.get(index)
        if piece is not None and piece.state is PieceState.DOWNLOADING:
            piece.state = PieceState.OPEN
            self._buffered.release(piece.size)
            self._call(Event.PIECES_OPENED, [index])
