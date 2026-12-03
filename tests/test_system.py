import sys
from pathlib import Path

import pytest

from btmc import system

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="no open file limit on Windows")

HARD = 1_000_000


@pytest.fixture
def limits(monkeypatch: pytest.MonkeyPatch) -> list[tuple[int, int]]:
    """
    The process's limits on open files are a soft limit of 100 and a hard one of
    :data:`HARD`, and what they're set to is recorded rather than set
    """
    import resource

    set_to: list[tuple[int, int]] = []
    monkeypatch.setattr(resource, "getrlimit", lambda _: (100, HARD))
    monkeypatch.setattr(resource, "setrlimit", lambda _, limits: set_to.append(limits))
    return set_to


def test_max_open_files(limits: list[tuple[int, int]], monkeypatch: pytest.MonkeyPatch):
    """The most files that can be open is the hard limit, and None if there isn't one"""
    import resource

    assert system.max_open_files() == HARD
    monkeypatch.setattr(resource, "getrlimit", lambda _: (100, resource.RLIM_INFINITY))
    assert system.max_open_files() is None


def test_open_files(tmp_path: Path):
    """Opening a file counts as one more"""
    before = system.open_files()
    with (tmp_path / "file").open("w"):
        assert system.open_files() == before + 1


def test_make_room_for_files(limits: list[tuple[int, int]]):
    """
    The soft limit is raised only as far as there's room for what's needed,
    on top of what's open already
    """
    open_now = system.open_files()
    assert system.raise_max_file_descriptors(500) == (100, open_now + 500)
    assert limits == [(open_now + 500, HARD)]


def test_room_already(limits: list[tuple[int, int]], monkeypatch: pytest.MonkeyPatch):
    """A soft limit with room for what's needed already isn't changed"""
    import resource

    monkeypatch.setattr(resource, "getrlimit", lambda _: (HARD, HARD))
    assert system.raise_max_file_descriptors(10) is None
    assert limits == []


def test_room_for_no_limit(limits: list[tuple[int, int]], monkeypatch: pytest.MonkeyPatch):
    """
    With no limit on what's needed, the soft limit is raised to the hard limit,
    unless it's there already
    """
    import resource

    assert system.raise_max_file_descriptors(None) == (100, HARD)
    assert limits == [(HARD, HARD)]
    monkeypatch.setattr(resource, "getrlimit", lambda _: (HARD, HARD))
    assert system.raise_max_file_descriptors(None) is None
    assert limits == [(HARD, HARD)]


def test_soft_limit_unlimited(limits: list[tuple[int, int]], monkeypatch: pytest.MonkeyPatch):
    """With no soft limit, there's nothing to raise"""
    import resource

    unlimited = resource.RLIM_INFINITY
    monkeypatch.setattr(resource, "getrlimit", lambda _: (unlimited, unlimited))
    assert system.raise_max_file_descriptors(None) is None
    assert system.raise_max_file_descriptors(10 ** 9) is None
    assert limits == []


def test_not_allowed(monkeypatch: pytest.MonkeyPatch):
    """When the system won't raise the soft limit, the error goes to the caller"""
    import resource

    def refuse(*args: object) -> None:
        raise ValueError("not allowed to raise maximum limit")

    monkeypatch.setattr(resource, "getrlimit", lambda _: (100, HARD))
    monkeypatch.setattr(resource, "setrlimit", refuse)
    with pytest.raises(ValueError):
        system.raise_max_file_descriptors(500)
