import sys
from pathlib import Path

import pytest

from btmc import system

from .fixtures import FakeLimits

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="no open file limit on Windows")

HARD = 1_000_000


def test_max_open_files(rlimits: FakeLimits):
    """The most files that can be open is the hard limit, and None if there isn't one"""
    rlimits(100, HARD)
    assert system.max_open_files() == HARD
    rlimits(100, None)
    assert system.max_open_files() is None


def test_open_files(tmp_path: Path):
    """Opening a file counts as one more"""
    before = system.open_files()
    with (tmp_path / "file").open("w"):
        assert system.open_files() == before + 1


def test_make_room_for_files(rlimits: FakeLimits):
    """
    The soft limit is raised only as far as there's room for what's needed,
    on top of what's open already
    """
    set_to = rlimits(100, HARD)
    open_now = system.open_files()
    assert system.raise_max_file_descriptors(500) == (100, open_now + 500)
    assert set_to == [(open_now + 500, HARD)]


def test_room_already(rlimits: FakeLimits):
    """A soft limit with room for what's needed already isn't changed"""
    set_to = rlimits(HARD, HARD)
    assert system.raise_max_file_descriptors(10) is None
    assert set_to == []


def test_room_for_no_limit(rlimits: FakeLimits):
    """
    With no limit on what's needed, the soft limit is raised to the hard limit,
    unless it's there already
    """
    set_to = rlimits(100, HARD)
    assert system.raise_max_file_descriptors(None) == (100, HARD)
    assert set_to == [(HARD, HARD)]
    rlimits(HARD, HARD)
    assert system.raise_max_file_descriptors(None) is None
    assert set_to == [(HARD, HARD)]


def test_soft_limit_unlimited(rlimits: FakeLimits):
    """With no soft limit, there's nothing to raise"""
    set_to = rlimits(None, None)
    assert system.raise_max_file_descriptors(None) is None
    assert system.raise_max_file_descriptors(10**9) is None
    assert set_to == []


def test_not_allowed(rlimits: FakeLimits):
    """When the system won't raise the soft limit, the error goes to the caller"""
    rlimits(100, HARD, refuse=True)
    with pytest.raises(ValueError):
        system.raise_max_file_descriptors(500)
