"""Utilities for handling system-specific runtime concerns"""

import os
import sys

if sys.platform != "win32":
    import resource


def max_open_files() -> int | None:
    """
    The most files the process can have open: the hard limit, which it can raise its
    soft limit up to. None without one, or on Windows, which has no such limit.
    """
    if sys.platform == "win32":
        return None
    _, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    return None if hard == resource.RLIM_INFINITY else hard


def open_files() -> int:
    """How many files the process has open, like CPython's subprocess counts them"""
    return len(os.listdir("/dev/fd"))


def raise_max_file_descriptors(needed: int | None) -> tuple[int, int] | None:
    """
    Raise the process's soft limit on open files if it's too low for ``needed``.
    ``needed`` is how much btmc needs by itself, so this attempts to raise the soft limit
    by needed + the number of currently open file descriptors.
    If the soft limit is already above needed + open fds, changes nothing.
    ``needed == None`` tries to raise the soft limit to the hard limit.

    Returns:
        tuple[int, int]: The soft limit before and after if it was changed,
        None: if it was unchanged.

    Raises:
        ValueError or OSError if the system won't allow it.
    """
    if sys.platform == "win32":
        return None
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if soft == resource.RLIM_INFINITY:
        return None
    if needed is None:
        target = hard
        if target == soft:
            return None
    else:
        target = open_files() + needed
        if target <= soft:
            return None
    resource.setrlimit(resource.RLIMIT_NOFILE, (target, hard))
    return soft, target
