"""
Adds tables of everything callbacks can be added for to the docs of each class with
callbacks, see :class:`.CallbackMixin`: its events, from the ``Literal`` of events it's
parametrized with, like ``SwarmEvent``, with each :class:`.Event`'s docstring,
and its states, from the enum it's parametrized with, with each state's docstring.
"""

from enum import StrEnum
from typing import Any, get_args, get_origin

from sphinx.application import Sphinx
from sphinx.pycode import ModuleAnalyzer

from btmc.protocol.events import CallbackMixin, Event


def _states_and_events(cls: type) -> tuple[type[StrEnum] | None, list[Event]]:
    """The class's states, if it has any, and its events, from the nearest parametrized base"""
    for klass in cls.__mro__:
        for base in getattr(klass, "__orig_bases__", ()):
            origin = get_origin(base)
            if isinstance(origin, type) and issubclass(origin, CallbackMixin):
                states, events = get_args(base)
                state_enum = states if isinstance(states, type) else None
                # a class without events has Never, which isn't an alias of a Literal
                value = getattr(events, "__value__", None)
                return state_enum, list(get_args(value)) if value is not None else []
    return None, []


def _add_events(
    app: Sphinx, what: str, name: str, obj: Any, options: Any, lines: list[str]
) -> None:
    if what != "class" or not isinstance(obj, type) or not issubclass(obj, CallbackMixin):
        return
    states, events = _states_and_events(obj)
    if not events and states is None:
        return
    lines += [
        "",
        ".. rubric:: Callbacks",
        "",
    ]
    if events:
        docs = ModuleAnalyzer.for_module(Event.__module__).find_attr_docs()
        lines += [
            ".. list-table:: Events",
            "   :header-rows: 1",
            "   :widths: 1 3",
            "",
            "   * - Event",
            "     - Description",
        ]
        for event in events:
            doc = [line.strip() for line in docs.get(("Event", event.name), []) if line.strip()]
            lines += [f"   * - :attr:`~.Event.{event.name}`", f"     - {' '.join(doc)}"]
        lines.append("")
    if states is not None:
        docs = ModuleAnalyzer.for_module(states.__module__).find_attr_docs()
        lines += [
            ".. list-table:: States",
            "   :header-rows: 1",
            "   :widths: 1 3",
            "",
            "   * - State",
            f"     - Description",
        ]
        for state in states:
            name = states.__name__
            doc = [line.strip() for line in docs.get((name, state.name), []) if line.strip()]
            lines += [f"   * - :attr:`~.{name}.{state.name}`", f"     - {' '.join(doc)}"]
        lines.append("")


def setup(app: Sphinx) -> dict[str, Any]:
    app.connect("autodoc-process-docstring", _add_events)
    return {"parallel_read_safe": True}
