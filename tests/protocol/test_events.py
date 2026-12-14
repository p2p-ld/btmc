import logging
from enum import StrEnum, auto
from typing import Literal, Never
from unittest.mock import Mock

import anyio
import pytest

from btmc.logging import BtmcLogger
from btmc.protocol.events import CallbackMixin, Event, Stateful
from btmc.protocol.shared import BanReason
from btmc.types import Addr

ADDR = Addr.parse("10.0.0.1", 1)
REASON = BanReason.BAD_DATA

type ThingEvent = Literal[Event.BAN, Event.PIECES_HAD]


class Thing(CallbackMixin[Never, ThingEvent]):
    def __init__(self) -> None:
        self._log = BtmcLogger(logging.getLogger("test.events"))
        super().__init__(ThingEvent)


class ThingState(StrEnum):
    IDLE = auto()
    BUSY = auto()
    DONE = auto()


class StatefulThing(Stateful[ThingState, ThingEvent]):
    def __init__(self) -> None:
        self._log = BtmcLogger(logging.getLogger("test.events"))
        super().__init__(ThingState.IDLE, ThingEvent)


@pytest.fixture
def thing() -> Thing:
    return Thing()


@pytest.fixture
def stateful() -> StatefulThing:
    return StatefulThing()


def test_events(thing: Thing, stateful: StatefulThing):
    """A class has callbacks for its own events, and its states"""
    assert set(thing._callbacks) == {Event.BAN, Event.PIECES_HAD}
    assert set(stateful._callbacks) == {Event.BAN, Event.PIECES_HAD, *ThingState}


def test_called_per_event(thing: Thing):
    """Callbacks are called with what the event gives them, only for their event, until removed"""
    ban, had = Mock(), Mock()
    thing.add_callback(Event.BAN, ban)
    thing.add_callback(Event.PIECES_HAD, had)
    thing._call(Event.BAN, ADDR, REASON)
    ban.assert_called_once_with(ADDR, REASON)
    had.assert_not_called()
    thing.remove_callback(Event.BAN, ban)
    thing._call(Event.BAN, ADDR, REASON)
    ban.assert_called_once_with(ADDR, REASON)


def test_events_by_name(thing: Thing):
    """Events can be given by their names, for code that isn't type checked"""
    ban = Mock()
    thing.add_callback("ban", ban)  # type: ignore[call-overload]
    thing._call(Event.BAN, ADDR, REASON)
    ban.assert_called_once_with(ADDR, REASON)


def test_unknown_event(thing: Thing):
    """Only a class's own events can have callbacks"""
    with pytest.raises(ValueError):
        thing.add_callback(Event.BLOCK, print)  # type: ignore[call-overload]
    with pytest.raises(ValueError):
        thing.remove_callback("nope", print)  # type: ignore[arg-type]


def test_raising_callback_is_logged(thing: Thing, caplog: pytest.LogCaptureFixture):
    """A callback that raises is logged, and the ones after it are still called"""
    after = Mock()
    thing.add_callback(Event.BAN, Mock(side_effect=ValueError("oops")))
    thing.add_callback(Event.BAN, after)
    thing._call(Event.BAN, ADDR, REASON)
    after.assert_called_once_with(ADDR, REASON)
    assert "oops" in caplog.text


def test_callback_removing_itself(thing: Thing):
    """A callback can remove itself while it's called, and the others are still called"""
    after = Mock()

    def once(addr: Addr, reason: BanReason) -> None:
        thing.remove_callback(Event.BAN, once)

    thing.add_callback(Event.BAN, once)
    thing.add_callback(Event.BAN, after)
    thing._call(Event.BAN, ADDR, REASON)
    thing._call(Event.BAN, ADDR, REASON)
    assert after.call_count == 2


def test_state_clashing_with_an_event():
    """A state with the same name as one of the class's events would share its callbacks"""

    class Clashing(StrEnum):
        BAN = auto()

    with pytest.raises(ValueError, match="both a state and an event"):
        Stateful(Clashing.BAN, ThingEvent)


def test_entering_a_state(stateful: StatefulThing):
    """Callbacks for a state are called with the object, once it's in that state"""
    entered: list[ThingState] = []
    stateful.add_callback(ThingState.BUSY, lambda thing: entered.append(thing.state))
    stateful._set_state(ThingState.DONE)
    stateful._set_state(ThingState.BUSY)
    assert entered == [ThingState.BUSY]
    with pytest.raises(AttributeError):
        stateful.state = ThingState.IDLE  # type: ignore[misc]


async def test_wait_state(stateful: StatefulThing):
    """
    Waiting for states returns once it enters one, even if it leaves it again before the waiter
    wakes up, and right away if it's in one already
    """
    with anyio.fail_after(1):
        await stateful.wait_state(ThingState.IDLE)
        async with anyio.create_task_group() as tg:
            tg.start_soon(stateful.wait_state, ThingState.BUSY, ThingState.DONE)
            await anyio.wait_all_tasks_blocked()
            stateful._set_state(ThingState.BUSY)
            stateful._set_state(ThingState.IDLE)
    assert not stateful._callbacks[ThingState.BUSY]
