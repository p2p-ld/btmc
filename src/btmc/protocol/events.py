"""
Everything that happens in the protocol that callbacks can be added for,
and what each one's callbacks are called with
"""

from __future__ import annotations

from collections.abc import Callable
from enum import StrEnum, auto
from typing import (
    TYPE_CHECKING,
    Any,
    Generic,
    Literal,
    Self,
    TypeAliasType,
    TypeVar,
    get_args,
    overload,
)

import anyio

from btmc.logging import Logged
from btmc.types import Addr, Block, PieceIndex

if TYPE_CHECKING:
    from btmc.protocol.messages import PeerMessage
    from btmc.protocol.peer import Peer
    from btmc.protocol.peer_picker import PeerSource
    from btmc.protocol.shared import BanReason
    from btmc.protocol.torrent import TorrentHandle


class Event(StrEnum):
    """
    Everything that can happen, apart from something changing state, see :class:`.Stateful`.
    Each class has some of them, given as a ``Literal`` of its events, like ``SwarmEvent``.
    An event's callbacks are called with the same things, whichever class it happens in.
    """

    BAN = auto()
    """A peer was banned. Called with its address, and the :class:`.BanReason`."""
    PAROLED = auto()
    """
    Peers were put on parole because a piece they sent blocks of failed its check.
    See :class:`.PiecePicker`
    """
    PAROLE_ENDED = auto()
    """
    Peers came off parole, because a piece they sent passed or they were forgotten.
    """
    BLOCK = auto()
    """A block we asked for arrived. Called with the block, its data, and who sent it."""
    CONNECTED = auto()
    """A peer's connection was made, see :attr:`.PeerState.CONNECTED`. Called with the peer."""
    CONNECT_FAILED = auto()
    """A connection to a peer ended before it was made. Called with the peer."""
    DISCONNECTED = auto()
    """A peer that was connected has gone. Called with the peer."""
    PEERS_FOUND = auto()
    """
    Peers were found, like by a tracker. Called with their addresses, the info hash
    of the swarm they're in, and the :class:`.PeerSource` they came from.
    """
    ADDED = auto()
    """A torrent was added. Called with the torrent."""
    REMOVED = auto()
    """A torrent was removed, or stopped because its client is stopping. Called with the torrent."""
    MESSAGE = auto()
    """A message arrived that changes something. Called with the peer and the message."""
    RELEASED = auto()
    """
    A peer won't answer requests we made, because it choked us or the connection closed.
    Called with the peer and the blocks we'd asked for, in order.
    """
    PIECES_OPENED = auto()
    """
    Pieces are open to fetch, because they were just wanted, or failed their check.
    Called with the pieces, in the order they were wanted.
    """
    PIECES_STARTED = auto()
    """Pieces' blocks are being asked for. Called with the pieces."""
    PIECES_ARRIVED = auto()
    """Every block of the pieces arrived, so they wait for their check. Called with the pieces."""
    PIECES_HAD = auto()
    """Pieces passed their check, or were found on disk. Called with the pieces."""


# the classes that only exist when type checking are names, for docs that evaluate the aliases
type BanCallback = Callable[[Addr, "BanReason"], None]
type AddrsCallback = Callable[[list[Addr]], None]
type BlockCallback = Callable[[Block, bytes, Addr], None]
type PeerCallback = Callable[["Peer"], None]
type PeersFoundCallback = Callable[[list[Addr], bytes, "PeerSource"], None]
type TorrentCallback = Callable[["TorrentHandle"], None]
type MessageCallback = Callable[["Peer", "PeerMessage"], None]
type ReleasedCallback = Callable[["Peer", list[Block]], None]
type PiecesCallback = Callable[[list[PieceIndex]], None]

S = TypeVar("S", bound=StrEnum)
"""A class's states, see :class:`.Stateful`"""
E = TypeVar("E", bound=StrEnum, contravariant=True)
"""
A class's events. Contravariant, so a class with an event is a ``CallbackMixin`` of that event,
and has its overloads.
"""


# not type parameters, which infer E's variance, and get it wrong for the self types below
class CallbackMixin(Logged, Generic[S, E]):  # noqa: UP046
    """
    Callbacks for a class's events, ``E``, and its states, ``S``: ``Never`` for a class
    without states. Callbacks for a state are called with the object, see :class:`.Stateful`.

    What each event's callbacks are called with is declared once, in the overloads here,
    and a class only has the overloads of its own events.
    Events and states are :class:`~enum.StrEnum` s, so they can be given as strings too.

    A callback that raises is logged to the class's own logger, see :class:`.Logged`,
    and skipped. Listeners don't stop each other hearing about an event,
    and can't break whatever fired it.

    Args:
        events: the class's events, a ``Literal`` of :class:`.Event` s, like ``SwarmEvent``
        states: the class's states. Raises ValueError if one is also an event.
    """

    def __init__(self, events: TypeAliasType | None = None, states: type[S] | None = None):
        self._callbacks: dict[StrEnum, list[Callable[..., None]]] = {}
        members = [*(states or []), *(get_args(events.__value__) if events else [])]
        for member in members:
            if member in self._callbacks:
                raise ValueError(f"{member} is both a state and an event")
            self._callbacks[member] = []

    @overload
    def add_callback(self, event: S, callback: Callable[[Self], None]) -> None: ...
    @overload
    def add_callback(
        self: CallbackMixin[Any, Literal[Event.BAN]],
        event: Literal[Event.BAN],
        callback: BanCallback,
    ) -> None: ...
    @overload
    def add_callback(
        self: CallbackMixin[Any, Literal[Event.PAROLED]],
        event: Literal[Event.PAROLED],
        callback: AddrsCallback,
    ) -> None: ...
    @overload
    def add_callback(
        self: CallbackMixin[Any, Literal[Event.PAROLE_ENDED]],
        event: Literal[Event.PAROLE_ENDED],
        callback: AddrsCallback,
    ) -> None: ...
    @overload
    def add_callback(
        self: CallbackMixin[Any, Literal[Event.BLOCK]],
        event: Literal[Event.BLOCK],
        callback: BlockCallback,
    ) -> None: ...
    @overload
    def add_callback(
        self: CallbackMixin[Any, Literal[Event.CONNECTED]],
        event: Literal[Event.CONNECTED],
        callback: PeerCallback,
    ) -> None: ...
    @overload
    def add_callback(
        self: CallbackMixin[Any, Literal[Event.CONNECT_FAILED]],
        event: Literal[Event.CONNECT_FAILED],
        callback: PeerCallback,
    ) -> None: ...
    @overload
    def add_callback(
        self: CallbackMixin[Any, Literal[Event.DISCONNECTED]],
        event: Literal[Event.DISCONNECTED],
        callback: PeerCallback,
    ) -> None: ...
    @overload
    def add_callback(
        self: CallbackMixin[Any, Literal[Event.PEERS_FOUND]],
        event: Literal[Event.PEERS_FOUND],
        callback: PeersFoundCallback,
    ) -> None: ...
    @overload
    def add_callback(
        self: CallbackMixin[Any, Literal[Event.ADDED]],
        event: Literal[Event.ADDED],
        callback: TorrentCallback,
    ) -> None: ...
    @overload
    def add_callback(
        self: CallbackMixin[Any, Literal[Event.REMOVED]],
        event: Literal[Event.REMOVED],
        callback: TorrentCallback,
    ) -> None: ...
    @overload
    def add_callback(
        self: CallbackMixin[Any, Literal[Event.MESSAGE]],
        event: Literal[Event.MESSAGE],
        callback: MessageCallback,
    ) -> None: ...
    @overload
    def add_callback(
        self: CallbackMixin[Any, Literal[Event.RELEASED]],
        event: Literal[Event.RELEASED],
        callback: ReleasedCallback,
    ) -> None: ...
    @overload
    def add_callback(
        self: CallbackMixin[Any, Literal[Event.PIECES_OPENED]],
        event: Literal[Event.PIECES_OPENED],
        callback: PiecesCallback,
    ) -> None: ...
    @overload
    def add_callback(
        self: CallbackMixin[Any, Literal[Event.PIECES_STARTED]],
        event: Literal[Event.PIECES_STARTED],
        callback: PiecesCallback,
    ) -> None: ...
    @overload
    def add_callback(
        self: CallbackMixin[Any, Literal[Event.PIECES_ARRIVED]],
        event: Literal[Event.PIECES_ARRIVED],
        callback: PiecesCallback,
    ) -> None: ...
    @overload
    def add_callback(
        self: CallbackMixin[Any, Literal[Event.PIECES_HAD]],
        event: Literal[Event.PIECES_HAD],
        callback: PiecesCallback,
    ) -> None: ...
    def add_callback(self, event: StrEnum, callback: Callable[..., None]) -> None:
        """Call ``callback`` whenever ``event`` happens"""
        if event not in self._callbacks:
            raise ValueError(f"no such event: {event}")
        self._callbacks[event].append(callback)

    def remove_callback(self, event: S | E, callback: Callable[..., None]) -> None:
        """Stop calling a callback, like when whatever added it goes away first"""
        if event not in self._callbacks:
            raise ValueError(f"no such event: {event}")
        self._callbacks[event].remove(callback)

    @overload
    def _call(self, event: S, payload: Self, /) -> None: ...
    @overload
    def _call(
        self: CallbackMixin[Any, Literal[Event.BAN]],
        event: Literal[Event.BAN],
        addr: Addr,
        reason: BanReason,
        /,
    ) -> None: ...
    @overload
    def _call(
        self: CallbackMixin[Any, Literal[Event.PAROLED]],
        event: Literal[Event.PAROLED],
        addrs: list[Addr],
        /,
    ) -> None: ...
    @overload
    def _call(
        self: CallbackMixin[Any, Literal[Event.PAROLE_ENDED]],
        event: Literal[Event.PAROLE_ENDED],
        addrs: list[Addr],
        /,
    ) -> None: ...
    @overload
    def _call(
        self: CallbackMixin[Any, Literal[Event.BLOCK]],
        event: Literal[Event.BLOCK],
        block: Block,
        data: bytes,
        sender: Addr,
        /,
    ) -> None: ...
    @overload
    def _call(
        self: CallbackMixin[Any, Literal[Event.CONNECTED]],
        event: Literal[Event.CONNECTED],
        peer: Peer,
        /,
    ) -> None: ...
    @overload
    def _call(
        self: CallbackMixin[Any, Literal[Event.CONNECT_FAILED]],
        event: Literal[Event.CONNECT_FAILED],
        peer: Peer,
        /,
    ) -> None: ...
    @overload
    def _call(
        self: CallbackMixin[Any, Literal[Event.DISCONNECTED]],
        event: Literal[Event.DISCONNECTED],
        peer: Peer,
        /,
    ) -> None: ...
    @overload
    def _call(
        self: CallbackMixin[Any, Literal[Event.PEERS_FOUND]],
        event: Literal[Event.PEERS_FOUND],
        addrs: list[Addr],
        info_hash: bytes,
        source: PeerSource,
        /,
    ) -> None: ...
    @overload
    def _call(
        self: CallbackMixin[Any, Literal[Event.ADDED]],
        event: Literal[Event.ADDED],
        torrent: TorrentHandle,
        /,
    ) -> None: ...
    @overload
    def _call(
        self: CallbackMixin[Any, Literal[Event.REMOVED]],
        event: Literal[Event.REMOVED],
        torrent: TorrentHandle,
        /,
    ) -> None: ...
    @overload
    def _call(
        self: CallbackMixin[Any, Literal[Event.MESSAGE]],
        event: Literal[Event.MESSAGE],
        peer: Peer,
        message: PeerMessage,
        /,
    ) -> None: ...
    @overload
    def _call(
        self: CallbackMixin[Any, Literal[Event.RELEASED]],
        event: Literal[Event.RELEASED],
        peer: Peer,
        blocks: list[Block],
        /,
    ) -> None: ...
    @overload
    def _call(
        self: CallbackMixin[Any, Literal[Event.PIECES_OPENED]],
        event: Literal[Event.PIECES_OPENED],
        pieces: list[PieceIndex],
        /,
    ) -> None: ...
    @overload
    def _call(
        self: CallbackMixin[Any, Literal[Event.PIECES_STARTED]],
        event: Literal[Event.PIECES_STARTED],
        pieces: list[PieceIndex],
        /,
    ) -> None: ...
    @overload
    def _call(
        self: CallbackMixin[Any, Literal[Event.PIECES_ARRIVED]],
        event: Literal[Event.PIECES_ARRIVED],
        pieces: list[PieceIndex],
        /,
    ) -> None: ...
    @overload
    def _call(
        self: CallbackMixin[Any, Literal[Event.PIECES_HAD]],
        event: Literal[Event.PIECES_HAD],
        pieces: list[PieceIndex],
        /,
    ) -> None: ...
    def _call(self, event: StrEnum, *args: Any) -> None:
        """Call the callbacks for an event"""
        # a copy, since callbacks can remove themselves
        for callback in list(self._callbacks[event]):
            try:
                callback(*args)
            except Exception:
                self._log.exception("callback %r for %s failed", callback, event)


class Stateful(CallbackMixin[S, E]):
    """
    Something whose state, one of ``S``, only it changes, with events ``E``,
    see :class:`.CallbackMixin`. Callbacks added for a state are called with it
    whenever it enters that state.

    Args:
        state: the state it starts in
        events: the class's events, a ``Literal`` of :class:`.Event` s
    """

    def __init__(self, state: S, events: TypeAliasType | None = None):
        super().__init__(events, type(state))
        self._state = state

    @property
    def state(self) -> S:
        return self._state

    def _set_state(self, state: S) -> None:
        self._state = state
        self._call(state, self)

    async def wait_state(self, *states: S) -> None:
        """
        Return once it's in one of the states, right away if it's in one already.
        Note that it is possible for the object to be in a different state upon the caller waking
        and running, because the eventloop will not necessarily scheduler the caller next.
        Returning from this just means that the state was *entered* since the caller waited.
        """
        if self._state in states:
            return
        entered = anyio.Event()

        def enter(_: object) -> None:
            entered.set()

        for state in states:
            self.add_callback(state, enter)
        try:
            await entered.wait()
        finally:
            for state in states:
                self.remove_callback(state, enter)
