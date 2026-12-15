import dataclasses
import ipaddress
import os
import tomllib
import warnings
from dataclasses import dataclass
from enum import StrEnum
from ipaddress import IPv4Network, IPv6Network
from pathlib import Path
from typing import Any, Self

import platformdirs
from torrent_models import LoadLimits

from btmc import system

CONFIG_FILE = "btmc.toml"
"""Where :meth:`.Config.from_toml` looks by default, in the current directory"""

DEFAULT_IP_BLOCKLIST = (
    "0.0.0.0/8",
    "::/128",
    "224.0.0.0/4",
    "ff00::/8",
    "240.0.0.0/4",
    "fe80::/10",
    "169.254.0.0/16",
)
"""
Addresses that can't be a peer or tracker: unspecified ("this network"), multicast,
reserved IPv4 (including the broadcast address), IPv6 link-local, which needs to know
which interface to use, and IPv4 link-local.
libtorrent refuses the unspecified and IPv6 link-local addresses too.
"""


class LogLevel(StrEnum):
    """How much to log, written in any case in TOML, like ``"debug"``"""

    DEBUG = "DEBUG"
    INFO = "INFO"
    WARNING = "WARNING"
    ERROR = "ERROR"
    CRITICAL = "CRITICAL"


@dataclass
class Connections:
    """
    Peer connections open at once, once their handshake is read. ``None`` is no limit.
    Incoming connections waiting for a handshake are limited by
    :attr:`.PeerConfig.max_handshaking` instead.
    """

    client: int | None = 200
    """
    Across all torrents. With the incoming connections waiting for a handshake and the
    torrents' open files, it's how many file descriptors the client needs: it raises the
    process's limit to make room for them when it starts. Lowered with a warning if
    that's more than the system allows (not on Windows).
    """
    torrent: int | None = 30
    """In each torrent"""
    ip: int | None = 2
    """
    From each IP address, in each torrent. More than one, since peers behind a VPN or NAT
    can share an address.
    """


@dataclass
class Announces:
    """Announces in progress at once. ``None`` is no limit."""

    client: int | None = 16
    """Across all torrents"""


@dataclass
class ClientConfig:
    """Settings for the :class:`.Client` as a whole"""

    listen_host: str | None = None
    """Address to take incoming connections on. ``None`` doesn't listen."""
    port: int = 6881
    """Port to listen on, or 0 for any free port. It's also the port we announce."""
    accept_backoff: float = 0.1
    """
    How long to stop taking connections when we're out of what they need,
    like file descriptors, doubled each time in a row until one is accepted
    """
    max_accept_backoff: float = 10
    ip_blocklist: list[IPv4Network | IPv6Network] = dataclasses.field(
        default_factory=lambda: [ipaddress.ip_network(net) for net in DEFAULT_IP_BLOCKLIST]
    )
    """
    Networks we never connect to or take connections from, like ``"10.0.0.0/8"``.
    Peers given as host names are looked up first. Defaults to :data:`.DEFAULT_IP_BLOCKLIST`;
    setting it replaces those, so include them to add to them.
    """
    privileged_ports: set[int] = dataclasses.field(default_factory=lambda: set(range(1024)))
    """Ports of system services, like 22 for SSH and 443 for HTTPS, which peers don't use"""
    refuse_privileged_ports: bool = False
    """
    Never connect to peers at :attr:`.privileged_ports`, so a tracker can't turn swarms
    against a service on one, like libtorrent's ``no_connect_privileged_ports``
    """

    def __post_init__(self) -> None:
        # networks come from TOML as strings, raising ValueError for ones like 10.0.0.1/8
        self.ip_blocklist = [ipaddress.ip_network(net) for net in self.ip_blocklist]
        self.privileged_ports = set(self.privileged_ports)


@dataclass
class PathConfig:
    """Where things are kept"""

    download_dir: Path = dataclasses.field(
        default_factory=lambda: platformdirs.user_cache_path("btmc")
    )
    """
    Where torrents go, each in a directory named by its info hash,
    unless :meth:`.Client.add` is given a directory for one.
    Defaults to the user cache directory, like ``~/Library/Caches/btmc`` on macOS
    and ``~/.cache/btmc`` on Linux.
    """
    state_dir: Path = dataclasses.field(
        default_factory=lambda: platformdirs.user_state_path("btmc")
    )
    """
    Where to keep which pieces of each torrent we have, apart from the torrents' own files,
    so nothing in a torrent can change it.
    Defaults to the user state directory, like ``~/Library/Application Support/btmc``
    on macOS and ``~/.local/state/btmc`` on Linux.
    """
    state_file: Path | None = None
    """Where to keep state between runs, like banned peers. ``None`` keeps nothing."""
    log_dir: Path | None = dataclasses.field(
        default_factory=lambda: platformdirs.user_log_path("btmc")
    )
    """
    Where to keep log files, ``None`` for none.
    Defaults to the user log directory, like ``~/Library/Logs/btmc`` on macOS.
    """

    def __post_init__(self) -> None:
        # paths come from TOML as strings
        if isinstance(self.download_dir, str):
            self.download_dir = Path(self.download_dir).expanduser()
        if isinstance(self.state_dir, str):
            self.state_dir = Path(self.state_dir).expanduser()
        if isinstance(self.state_file, str):
            self.state_file = Path(self.state_file)
        if isinstance(self.log_dir, str):
            self.log_dir = Path(self.log_dir).expanduser()


@dataclass
class TorrentConfig:
    """Settings for checking each torrent's pieces, and for reading .torrent files"""

    hash_threads: int = dataclasses.field(default_factory=lambda: os.cpu_count() or 1)
    """Pieces being hash checked at once, across all torrents. Defaults to the number of CPUs."""
    max_open_files: int = 40
    """
    Torrents' files open at once, to read or write pieces, across all torrents.
    More reads and writes wait for one to finish. Defaults to libtorrent's.
    """
    max_buffered_bytes: int = 1024**3
    """
    Bytes of pieces held in memory, across all torrents: a piece counts in full from when it's
    started until it's checked and written, and no piece starts that wouldn't fit.
    A torrent whose pieces are bigger than this can't be added.
    """
    load_limits: LoadLimits = dataclasses.field(default_factory=LoadLimits.libtorrent)
    """
    Limits on the .torrent files we read, like how many pieces they can have.
    Defaults to libtorrent's. In TOML it's a table, whose settings replace those defaults
    one by one, like ``[torrents.load_limits]`` then ``max_pieces = 100000``.
    """

    def __post_init__(self) -> None:
        if isinstance(self.load_limits, dict):
            self.load_limits = dataclasses.replace(LoadLimits.libtorrent(), **self.load_limits)


@dataclass
class SwarmConfig:
    """
    Settings for each torrent's :class:`.Swarm`, and how its :class:`.PeerPicker`
    picks peers to connect to
    """

    connect_interval: float = 5
    """How often to look for peers to connect to, when nothing else prompts it"""
    retry: float = 30
    """How long to wait before connecting to a peer again, after a connection that didn't fail"""
    backoff: float = 30
    """
    How long to wait before retrying a peer whose connection failed, doubled for each failure
    in a row, see :attr:`.CloseReason.failed`
    """
    max_failures: int = 3
    """Failures in a row before giving up on a peer for good"""
    max_candidates: int = 3000
    """
    Peers each torrent knows of to connect to, like libtorrent's ``max_peerlist_size``.
    This includes connected as well as yet-to-be-connected peers,
    because it is used for ranked peer cycling,
    so must be larger than the maximum number of peers per torrent.
    """
    turnover: float = 0.04
    """
    The share of a torrent's connections that are cycled out for better peers each time,
    like libtorrent's ``peer_turnover``, at least one. 0 turns cycling off.
    """
    turnover_rate_half_life: float = 30
    """
    How quickly a peer's download rate forgets what it sent before: what it sent this long ago
    counts half as much as what it sends now, so a peer that slows down ranks lower soon after
    """
    turnover_grace: float = 60
    """How long a peer is connected before it can be cycled out, so its rate means something"""

    turnover_cutoff: float = 0.9
    """
    How full a torrent's connections, see :attr:`.Connections.torrent`, are before any are
    cycled out, like libtorrent's ``peer_turnover_cutoff``. Without a limit, none are.
    """
    turnover_interval: float = 300
    """How often connections are cycled out, like libtorrent's ``peer_turnover_interval``"""
    max_chokes: float = 10
    """
    Chokes a peer can send us in quick succession before it's banned, each counting half
    as much every :attr:`.choke_half_life`. Chokes that answer a change in whether we're
    interested don't count. BEP 3's choking algorithm changes who it chokes once every
    10 seconds, so an honest peer stays far below this.
    """
    choke_half_life: float = 10
    """How quickly :attr:`.max_chokes` forgets the chokes a peer sent before"""


@dataclass
class PeerConfig:
    """Settings for each :class:`.Peer`"""

    connect_timeout: float = 15
    handshake_timeout: float = 10
    request_timeout: float = 60
    """How long pending requests can go without a block arriving, before giving up on the peer"""
    idle_timeout: float = 120
    """How long a peer can go without sending anything, when we're not waiting on it"""
    timeout_check_interval: float = 5
    """How often each peer checks the timeouts above, so how late they can be"""
    keepalive_interval: float = 60
    pipeline_depth: int = 32
    """Requests in flight per peer, in 16 KiB blocks"""
    max_unknown_message_size: int = 1024 * 1024
    """
    The longest message of an extension we don't speak that we skip, in bytes.
    A longer one closes the connection, like libtorrent's limit on every message.
    """
    max_wasted_bytes: int = 1024 * 1024
    """
    Bytes a peer can send that we didn't ask for, in blocks we didn't request and messages
    of extensions we don't speak, before the connection closes
    """
    max_requests: int = 300
    """
    Requests a peer can send before the connection closes, like libtorrent's limit while
    it's choking a peer: we never unchoke, so a peer should never send any
    """
    connections: Connections = dataclasses.field(default_factory=Connections)
    max_lookups: int = 4
    """
    Peers given as host names being looked up at once, across all torrents.
    """
    max_handshaking: int = 20
    """
    Incoming connections waiting for their handshake, across all torrents.
    While this many are, no more are accepted: they wait to be, queued by the system.
    Kept apart from :attr:`.connections`, so connections that never send a handshake
    can't take places from peers that do.
    """
    max_handshaking_per_ip: int = 2
    """
    Incoming connections waiting for their handshake from each IP address. More are closed
    as soon as they're accepted, so one address can't hold every place in
    :attr:`.max_handshaking` and keep out peers that do send handshakes.
    """

    def __post_init__(self) -> None:
        if isinstance(self.connections, dict):
            self.connections = Connections(**self.connections)


@dataclass
class TrackerConfig:
    """Settings for announcing to trackers"""

    announce_timeout: float = 15
    """
    How long one announce can take, from looking up the tracker to its answer.
    Each request is sent once: a tracker that doesn't answer in time is backed off.
    """
    announce_retry: float = 300
    """How long to wait before announcing again when a tracker refused, or didn't say"""
    backoff: float = 15
    """
    How long every torrent waits before announcing to a tracker that didn't answer,
    doubled for each failure in a row
    """
    max_backoff: float = 3600
    min_interval: float = 60
    """The shortest wait between announces. A tracker that asks for a longer one gets it."""
    max_interval: float = 86400
    """
    The longest wait between announces, so a tracker that asks for a huge one
    doesn't stop us announcing to it
    """
    stopped_timeout: float = 5
    """How long to wait for trackers when announcing that we stopped"""
    numwant: int = 50
    """Peers to ask trackers for"""
    max_response_size: int = 1024 * 1024
    """The most bytes an HTTP tracker's answer can be, unpacked if it's compressed"""
    max_redirects: int = 3
    """Redirects to follow for one HTTP announce, checking each new url like the first"""
    max_ignored_packets: int = 64
    """
    Packets a UDP tracker can send that aren't the expected announce response before failing
    """
    announces: Announces = dataclasses.field(default_factory=Announces)

    def __post_init__(self) -> None:
        if isinstance(self.announces, dict):
            self.announces = Announces(**self.announces)


@dataclass
class LogConfig:
    """Settings for logging. Log files go in :attr:`.PathConfig.log_dir`."""

    root: str | None = None
    """
    The logger of an application that sets up its own logging, like ``"sciop"``, to log
    under, ignoring the settings below. See :func:`.init_logger`.
    """
    level_stderr: LogLevel = LogLevel.WARNING
    level_file: LogLevel = LogLevel.INFO

    def __post_init__(self) -> None:
        # levels come from TOML in any case
        self.level_stderr = LogLevel(self.level_stderr.upper())
        self.level_file = LogLevel(self.level_file.upper())


@dataclass
class Config:
    """
    Settings for a :class:`.Client`, in groups. Times are in seconds.

    Load them from a TOML file with :meth:`.from_toml`, with a table for each group,
    like ``[peers]`` then ``idle_timeout = 120``.
    """

    client: ClientConfig = dataclasses.field(default_factory=ClientConfig)
    paths: PathConfig = dataclasses.field(default_factory=PathConfig)
    torrents: TorrentConfig = dataclasses.field(default_factory=TorrentConfig)
    swarm: SwarmConfig = dataclasses.field(default_factory=SwarmConfig)
    peers: PeerConfig = dataclasses.field(default_factory=PeerConfig)
    trackers: TrackerConfig = dataclasses.field(default_factory=TrackerConfig)
    logging: LogConfig = dataclasses.field(default_factory=LogConfig)

    def __post_init__(self) -> None:
        # groups come from TOML as tables
        for field in dataclasses.fields(self):
            if isinstance(value := getattr(self, field.name), dict):
                assert isinstance(field.type, type)
                setattr(self, field.name, field.type(**value))
        self._clamp_connections()
        self._clamp_candidates()

    @property
    def total_file_descriptors(self) -> int | None:
        """
        The most file descriptors the client can have open: peer connections,
        incoming connections waiting for their handshake, and torrents' open files.
        None if connections aren't limited.
        """
        client = self.peers.connections.client
        if client is None:
            return None
        return client + self.peers.max_handshaking + self.torrents.max_open_files

    def _clamp_connections(self) -> None:
        """
        Ensure that :attr:`.total_max_descriptors` is below the hard limit on open files,
        which is the most the client can raise the process's limit to when it starts.
        If it isn't, clamp the connections to what's left.
        """
        files = system.max_open_files()
        total = self.total_file_descriptors
        if files is not None and (total is None or total > files):
            most = max(1, files - self.peers.max_handshaking - self.torrents.max_open_files)
            warnings.warn(
                f"connections.client is {self.peers.connections.client}, "
                f"but only {files} files can be open, "
                f"with {self.peers.max_handshaking} waiting for a handshake and "
                f"{self.torrents.max_open_files} of torrents' files, "
                f"so it has been clamped to {most}",
                stacklevel=4,
            )
            connections = dataclasses.replace(self.peers.connections, client=most)
            self.peers = dataclasses.replace(self.peers, connections=connections)

    def _clamp_candidates(self) -> None:
        """
        Ensure that :attr:`.SwarmConfig.max_candidates` is more than a torrent's connections,
        which it counts too, so there's room for peers to connect to next.
        If it isn't, raise it to one more.
        """
        torrent = self.peers.connections.torrent
        if torrent is not None and self.swarm.max_candidates <= torrent:
            warnings.warn(
                f"swarm.max_candidates is {self.swarm.max_candidates}, "
                f"but it counts connected peers too, and connections.torrent is {torrent}, "
                f"so it has been raised to {torrent + 1}",
                stacklevel=4,
            )
            self.swarm = dataclasses.replace(self.swarm, max_candidates=torrent + 1)

    @classmethod
    def from_toml(cls, path: Path | str | None = None, **settings: Any) -> Self:
        """
        Load settings from a TOML file, with defaults for anything it leaves out.

        Args:
            path: the file. By default, ``btmc.toml`` in the current directory if there is one,
                and all defaults if there isn't.
            settings: settings to use instead of the file's, as tables, like
                ``logging={"level_stderr": "debug"}``. A dict is merged into the file's
                table, keeping its other settings; a group, like ``ClientConfig(port=0)``,
                replaces the whole table.
        """
        if path is None:
            path = Path(CONFIG_FILE)
            if not path.exists():
                return cls(**settings)
        with open(path, "rb") as f:
            values = tomllib.load(f)
        return cls(**_merge_dicts(values, settings))


def _merge_dicts(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    """``base`` with ``override``'s values in place, merging tables into tables"""
    merged = dict(base)
    for key, value in override.items():
        if isinstance(value, dict) and isinstance(merged.get(key), dict):
            merged[key] = _merge_dicts(merged[key], value)
        else:
            merged[key] = value
    return merged
