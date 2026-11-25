class BtmcError(Exception):
    """Something btmc raises on purpose"""


class ClientError(BtmcError):
    """Something went wrong with a :class:`.Client`"""


class TorrentError(BtmcError):
    """Something went wrong with a :class:`.TorrentState`"""


class TorrentStopped(TorrentError):
    """
    The torrent stopped before the pieces being waited for arrived.
    If it stopped because something went wrong, that's the ``__cause__``.
    """


class SwarmError(BtmcError):
    """Something went wrong with a :class:`.Swarm`"""


class PeerError(BtmcError):
    """The peer broke the protocol"""


class MalformedMessage(PeerError, ValueError):
    """The peer sent a message whose length is wrong for its kind, which no working client does"""


class TrackerError(BtmcError):
    """The tracker didn't answer, refused, or sent something we can't use"""


class TrackerRefused(TrackerError):
    """
    The tracker answered, but refused the announce.
    It's up, and might take announces for other torrents.
    """
