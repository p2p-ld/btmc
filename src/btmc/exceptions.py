import errno

RESOURCE_ERRORS = {errno.EMFILE, errno.ENFILE, errno.ENOBUFS, errno.ENOMEM}
"""
``errno`` of an ``OSError`` that means we're out of something, like file descriptors,
rather than that anything is wrong with what we tried. It frees up, so it's waited out.
"""


class BtmcError(Exception):
    """Something btmc raises on purpose"""


class ClientError(BtmcError):
    """Something went wrong with a :class:`.Client`"""


class TorrentError(BtmcError):
    """Something went wrong with a :class:`.TorrentHandle`"""


class TorrentStopped(TorrentError):
    """
    The torrent was stopped before the pieces being waited for arrived,
    with :meth:`.TorrentHandle.stop`, by being removed, or by its client stopping
    """


class TorrentErrored(TorrentError):
    """
    Something went wrong with the torrent, which is the ``__cause__``.
    Usually it stopped, :attr:`.TorrentState.ERRORED`, which :meth:`.TorrentHandle.run` raises,
    and so does any fetch that was waiting on it.
    """


class PieceMissing(TorrentError, LookupError):
    """A piece being waited for wasn't there when the wait ended, see :meth:`.PiecePicker.wait`"""


class SwarmError(BtmcError):
    """Something went wrong with a :class:`.Swarm`"""


class PeerError(BtmcError):
    """The peer broke the protocol"""


class MalformedMessage(PeerError, ValueError):
    """The peer sent a message whose length is wrong for its kind, which no working client does"""


class ConnectedToOurselves(PeerError):
    """The peer's handshake has our own peer id, so the connection is to ourselves"""


class TrackerError(BtmcError):
    """The tracker didn't answer, refused, or sent something we can't use"""


class BadTrackerUrl(TrackerError, ValueError):
    """A tracker url we can't announce to: not HTTP(S) or UDP, or without a valid host and port"""


class TrackerRefused(TrackerError):
    """
    The tracker answered, but refused the announce.
    It's up, and might take announces for other torrents.
    """
