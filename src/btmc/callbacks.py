"""Telling whoever's listening that something happened"""

from collections.abc import Callable, Hashable, Iterable
from typing import TypeAliasType, get_args

from btmc.logging import Logged


class CallbackMixin[E: Hashable, **P](Logged):
    """
    Callbacks for a class's events: ``E`` is what can happen,
    and ``P`` what every callback is called with.

    A class whose events call different kinds of callback uses ``...`` for ``P``,
    and declares an ``@overload`` of :meth:`.add_callback` (and :meth:`.remove_callback`,
    if it's used) for each kind, under ``if TYPE_CHECKING:``.

    A callback that raises is logged to the class's own logger, see :class:`.Logged`,
    and skipped. Listeners don't stop each other hearing about an event,
    and can't break whatever fired it.

    Args:
        events: everything that can happen: an :class:`~enum.Enum`,
            or a ``type`` alias of a ``Literal``, like ``SwarmEvent``
    """

    def __init__(self, events: TypeAliasType | Iterable[E]) -> None:
        members: Iterable[E] = (
            get_args(events.__value__) if isinstance(events, TypeAliasType) else events
        )
        self._callbacks: dict[E, list[Callable[P, None]]] = {event: [] for event in members}

    def add_callback(self, event: E, callback: Callable[P, None]) -> None:
        """Call ``callback`` whenever ``event`` happens"""
        if event not in self._callbacks:
            raise ValueError(f"no such event: {event}")
        self._callbacks[event].append(callback)

    def remove_callback(self, event: E, callback: Callable[P, None]) -> None:
        """Stop calling a callback, like when whatever added it goes away first"""
        if event not in self._callbacks:
            raise ValueError(f"no such event: {event}")
        self._callbacks[event].remove(callback)

    def _call(self, event: E, *args: P.args, **kwargs: P.kwargs) -> None:
        """Call the callbacks for an event"""
        # a copy, since callbacks can remove themselves
        for callback in list(self._callbacks[event]):
            try:
                callback(*args, **kwargs)
            except Exception:
                self._log.exception("callback %r for %s failed", callback, event)
