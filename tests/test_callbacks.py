import logging
from enum import Enum
from typing import Literal
from unittest.mock import Mock

import pytest

from btmc.callbacks import CallbackMixin
from btmc.logging import BtmcLogger

type Event = Literal["a", "b"]


class Thing(CallbackMixin[Event, [int]]):
    def __init__(self) -> None:
        self._log = BtmcLogger(logging.getLogger("test.callbacks"))
        super().__init__(Event)


class Color(Enum):
    RED = 1
    BLUE = 2


class EnumThing(CallbackMixin[Color, [int]]):
    def __init__(self) -> None:
        self._log = BtmcLogger(logging.getLogger("test.callbacks"))
        super().__init__(Color)


@pytest.mark.parametrize(
    ("cls", "events"), [(Thing, {"a", "b"}), (EnumThing, {Color.RED, Color.BLUE})]
)
def test_events(cls: type[Thing | EnumThing], events: set):
    """The events can be given as a Literal alias or an Enum"""
    assert set(cls()._callbacks) == events


def test_called_per_event():
    """Callbacks are called with what the event gives them, only for their event, until removed"""
    thing = Thing()
    a, b = Mock(), Mock()
    thing.add_callback("a", a)
    thing.add_callback("b", b)
    thing._call("a", 1)
    a.assert_called_once_with(1)
    b.assert_not_called()
    thing.remove_callback("a", a)
    thing._call("a", 2)
    a.assert_called_once_with(1)


def test_unknown_event():
    thing = Thing()
    with pytest.raises(ValueError):
        thing.add_callback("c", print)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        thing.remove_callback("c", print)  # type: ignore[arg-type]


def test_raising_callback_is_logged(caplog: pytest.LogCaptureFixture):
    """A callback that raises is logged, and the ones after it are still called"""
    thing = Thing()
    after = Mock()
    thing.add_callback("a", Mock(side_effect=ValueError("oops")))
    thing.add_callback("a", after)
    thing._call("a", 1)
    after.assert_called_once_with(1)
    assert "oops" in caplog.text


def test_callback_removing_itself():
    """A callback can remove itself while it's called, and the others are still called"""
    thing = Thing()
    after = Mock()

    def once(value: int) -> None:
        thing.remove_callback("a", once)

    thing.add_callback("a", once)
    thing.add_callback("a", after)
    thing._call("a", 1)
    thing._call("a", 2)
    assert after.call_count == 2
