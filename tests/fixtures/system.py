from collections.abc import Callable

import pytest

__all__ = ["FakeLimits", "rlimits"]

type FakeLimits = Callable[..., list[tuple[int, int]]]


@pytest.fixture
def rlimits(monkeypatch: pytest.MonkeyPatch) -> FakeLimits:
    """
    Fakes the process's soft and hard limits on open files, ``None`` for unlimited.
    Returns what they're set to, recorded rather than set, or with ``refuse``,
    refused like the system refuses raising them past the hard limit.
    """
    # not on Windows, which has no such limits
    import resource

    set_to: list[tuple[int, int]] = []

    def fake(soft: int | None, hard: int | None, *, refuse: bool = False) -> list[tuple[int, int]]:
        limits = tuple(resource.RLIM_INFINITY if limit is None else limit for limit in (soft, hard))
        monkeypatch.setattr(resource, "getrlimit", lambda _: limits)

        def setrlimit(_: int, limits: tuple[int, int]) -> None:
            if refuse:
                raise ValueError("not allowed to raise maximum limit")
            set_to.append(limits)

        monkeypatch.setattr(resource, "setrlimit", setrlimit)
        return set_to

    return fake
