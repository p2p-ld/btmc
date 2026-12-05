import dataclasses
import sys
from ipaddress import ip_network
from pathlib import Path

import pytest
from torrent_models import LoadLimits

from btmc import Config
from btmc.config import (
    DEFAULT_IP_BLOCKLIST,
    ClientConfig,
    Connections,
    PeerConfig,
    SwarmConfig,
)

from .fixtures import FakeLimits


def test_from_toml(tmp_path: Path):
    """
    Each group is a table, whose settings replace defaults, and the rest are left as they are,
    down to the scopes of a limit
    """
    path = tmp_path / "custom.toml"
    path.write_text(
        '[client]\nlisten_host = "0.0.0.0"\n[peers]\nidle_timeout = 10\n'
        "connections = { torrent = 10 }\n"
    )
    config = Config.from_toml(path)
    assert config == Config(
        client=ClientConfig(listen_host="0.0.0.0"),
        peers=PeerConfig(idle_timeout=10, connections=Connections(torrent=10)),
    )
    assert config.peers.connections.client == Connections().client


def test_from_toml_in_cwd(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """By default it reads btmc.toml in the current directory, and is all defaults without one"""
    monkeypatch.chdir(tmp_path)
    assert Config.from_toml() == Config()
    (tmp_path / "btmc.toml").write_text("[client]\nport = 7000\n")
    assert Config.from_toml() == Config(client=ClientConfig(port=7000))


def test_from_toml_with_settings(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """
    Settings passed in win over the file's, with or without a file. Dicts are merged into
    the file's tables, down to the scopes of a limit, and groups replace them.
    """
    monkeypatch.chdir(tmp_path)
    assert Config.from_toml(client={"port": 0}) == Config(client=ClientConfig(port=0))
    (tmp_path / "btmc.toml").write_text(
        '[client]\nlisten_host = "0.0.0.0"\nport = 7000\n[peers]\nconnections = { client = 5 }\n'
    )
    config = Config.from_toml(client={"port": 0}, peers={"connections": {"torrent": 2}})
    assert config == Config(
        client=ClientConfig(listen_host="0.0.0.0", port=0),
        peers=PeerConfig(connections=Connections(client=5, torrent=2)),
    )
    assert Config.from_toml(client=ClientConfig(port=0)).client == ClientConfig(port=0)
    with pytest.raises(TypeError):
        Config.from_toml(client={"prot": 0})


def test_paths_from_toml(tmp_path: Path):
    path = tmp_path / "btmc.toml"
    path.write_text('[paths]\nstate_file = "state/btmc.json"\nstate_dir = "~/state"\n')
    config = Config.from_toml(path)
    assert config.paths.state_file == Path("state/btmc.json")
    assert config.paths.state_dir == Path.home() / "state"


@pytest.mark.network_policy
def test_ip_blocklist(tmp_path: Path):
    """Networks come from TOML as strings, and setting them replaces the defaults"""
    default = [ip_network(net) for net in DEFAULT_IP_BLOCKLIST]
    assert Config().client.ip_blocklist == default
    path = tmp_path / "btmc.toml"
    path.write_text('[client]\nip_blocklist = ["10.0.0.0/8", "fd00::/8"]\n')
    blocklist = Config.from_toml(path).client.ip_blocklist
    assert blocklist == [ip_network("10.0.0.0/8"), ip_network("fd00::/8")]
    with pytest.raises(ValueError):
        ClientConfig(ip_blocklist=["10.0.0.1/8"])  # type: ignore[list-item]


@pytest.mark.parametrize(
    ("hard", "configured", "connections"),
    [
        (1024, 200, 200),
        (200, 200, 140),
        (1024, None, 964),
        (None, None, None),
    ],
    ids=["fits", "too many", "no limit with a file limit", "unlimited"],
)
@pytest.mark.skipif(sys.platform == "win32", reason="no open file limit to read on Windows")
@pytest.mark.limits
def test_connections_fit_in_open_files(
    rlimits: FakeLimits,
    recwarn: pytest.WarningsRecorder,
    hard: int | None,
    configured: int | None,
    connections: int | None,
):
    """
    Connections are capped so they fit in the hard limit on open files, which the client can
    raise the process's soft limit to, with the incoming connections waiting for their
    handshake (20 by default) and torrents' open files (40 by default), warning that
    the setting is too high. The soft limit doesn't count.
    """
    rlimits(100, hard)
    config = Config(peers=PeerConfig(connections=Connections(client=configured)))
    assert config.peers.connections.client == connections
    assert config.peers.max_handshaking == 20
    assert config.torrents.max_open_files == 40
    assert len(recwarn) == (connections != configured)


@pytest.mark.parametrize(
    ("torrent", "configured", "candidates"),
    [(30, 3000, 3000), (30, 30, 31), (None, 10, 10)],
    ids=["more", "too few", "unlimited connections"],
)
@pytest.mark.limits
def test_candidates_outnumber_connections(
    recwarn: pytest.WarningsRecorder,
    torrent: int | None,
    configured: int,
    candidates: int,
):
    """
    A torrent knows more peers than it can be connected to, since the ones it knows
    count the connected ones, warning that the setting is too low
    """
    config = Config(
        swarm=SwarmConfig(max_candidates=configured),
        peers=PeerConfig(connections=Connections(torrent=torrent)),
    )
    assert config.swarm.max_candidates == candidates
    raised = [w for w in recwarn if "max_candidates" in str(w.message)]
    assert len(raised) == (candidates != configured)


@pytest.mark.limits
def test_load_limits(tmp_path: Path):
    """Limits default to libtorrent's, and each one in the TOML table replaces its default"""
    assert Config().torrents.load_limits == LoadLimits.libtorrent()
    path = tmp_path / "btmc.toml"
    path.write_text("[torrents.load_limits]\nmax_pieces = 100\n")
    limits = Config.from_toml(path).torrents.load_limits
    assert limits == dataclasses.replace(LoadLimits.libtorrent(), max_pieces=100)


@pytest.mark.parametrize(
    "toml",
    [
        "max_peers = 10\n",
        "[peers]\nidle_timout = 10\n",
        "[torrents.load_limits]\nmax_piece = 100\n",
        # a scope the limit isn't counted in
        "[trackers]\nannounces = { ip = 2 }\n",
    ],
)
def test_unknown_settings(tmp_path: Path, toml: str):
    """Unknown settings are an error, in any group"""
    path = tmp_path / "btmc.toml"
    path.write_text(toml)
    with pytest.raises(TypeError):
        Config.from_toml(path)


def test_missing_file(tmp_path: Path):
    """A file that was asked for but isn't there is an error"""
    with pytest.raises(FileNotFoundError):
        Config.from_toml(tmp_path / "missing.toml")
