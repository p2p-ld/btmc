import functools
import inspect
from collections.abc import Callable, Coroutine
from typing import Any

import anyio
import pytest

from .fixtures import *

TIMEOUT = 10
"""How many seconds an async test can run before it fails, unless it has a ``timeout`` mark"""


def pytest_itemcollected(item: pytest.Item) -> None:
    """Run each async test under a time limit, so one that hangs fails instead"""
    if isinstance(item, pytest.Function) and inspect.iscoroutinefunction(item.obj):
        mark = item.get_closest_marker("timeout")
        item.obj = _time_limited(item.obj, TIMEOUT if mark is None else mark.args[0])


def _time_limited(
    test: Callable[..., Coroutine[Any, Any, None]], seconds: float
) -> Callable[..., Coroutine[Any, Any, None]]:
    @functools.wraps(test)
    async def time_limited(*args: Any, **kwargs: Any) -> None:
        with anyio.fail_after(seconds):
            await test(*args, **kwargs)

    return time_limited


# before pytest deselects by mark, so -m safety sees the marks added here
@pytest.hookimpl(tryfirst=True)
def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    """Tests with a kind of safety mark, described in pyproject.toml as "safety: ...", are safety"""
    kinds = []
    for line in config.getini("markers"):
        name, _, description = line.partition(":")
        if description.strip().startswith("safety:"):
            kinds.append(name)
    for item in items:
        if any(item.get_closest_marker(kind) for kind in kinds):
            item.add_marker(pytest.mark.safety)


@pytest.fixture(scope="session")
def anyio_backend() -> str:
    """One event loop for the whole session, so the tracker and seeders can be shared by tests"""
    return "asyncio"
