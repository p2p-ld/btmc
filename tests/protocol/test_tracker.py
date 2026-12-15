import gzip
import struct
from unittest.mock import MagicMock

import anyio
import httpx
import pytest
from anyio.abc import SocketAttribute

from btmc import Config
from btmc.config import TrackerConfig
from btmc.exceptions import BadTrackerUrl, TrackerError
from btmc.protocol.messages import AnnounceRequest, AnnounceResponse
from btmc.protocol.tracker import announce
from btmc.types import Addr, TrackerUrl

REQUEST = AnnounceRequest(info_hash=bytes(20), peer_id=bytes(20), port=1)

tracker_names = pytest.mark.parametrize(
    "names",
    [{"tracker.example": "10.0.0.1", "moved.example": "10.0.0.2", "inside.example": "127.0.0.1"}],
    indirect=True,
)
"""For trackers given by name, one of them on this machine"""


@pytest.mark.parametrize(
    "config", [{"trackers": TrackerConfig(announce_timeout=0.2)}], indirect=True
)
@pytest.mark.limits
async def test_unanswered_announce_times_out(config):
    """A tracker that doesn't answer fails the announce once the timeout is up, sent only once"""
    async with await anyio.create_udp_socket(local_host="127.0.0.1") as silent:
        url = f"udp://127.0.0.1:{silent.extra(SocketAttribute.local_port)}/announce"
        with pytest.raises(TrackerError):
            await announce(url, REQUEST, config=config)
        packets = []
        with anyio.move_on_after(0.2):
            async for packet, _ in silent:
                packets.append(packet)
    assert len(packets) == 1


@pytest.mark.validation
async def test_udp_junk_is_skipped(config):
    """
    Packets that are malformed, for another transaction, or of the wrong kind
    don't end the announce, since anyone can send them
    """
    async with await anyio.create_udp_socket(local_host="127.0.0.1") as fake:
        url = f"udp://127.0.0.1:{fake.extra(SocketAttribute.local_port)}/announce"

        async def answer(action: int, body: bytes) -> None:
            """Answer the next request with junk, then with this"""
            packet, addr = await fake.receive()
            (txid,) = struct.unpack(">I", packet[12:16])
            junk = [
                b"\x00\x00\x00\x01",
                struct.pack(">II", 9, txid),
                # a connect and an announce response, too short
                struct.pack(">IIH", 0, txid, 1),
                struct.pack(">III", 1, txid, 60),
                # for another transaction
                struct.pack(">IIQ", 0, txid ^ 1, 5),
                struct.pack(">IIIII", 1, txid ^ 1, 60, 0, 0),
                # the other kind of response
                (
                    struct.pack(">IIIII", 1, txid, 60, 0, 0)
                    if action == 0
                    else struct.pack(">IIQ", 0, txid, 5)
                ),
            ]
            for reply in [*junk, struct.pack(">II", action, txid) + body]:
                await fake.sendto(reply, *addr)

        async def tracker() -> None:
            await answer(0, struct.pack(">Q", 7))
            await answer(1, struct.pack(">III", 60, 0, 0) + bytes([10, 0, 0, 1, 0, 80]))

        async with anyio.create_task_group() as tg:
            tg.start_soon(tracker)
            response = await announce(url, REQUEST, config=config)
    assert response == AnnounceResponse(60, [Addr.parse("10.0.0.1", 80)])


@pytest.mark.parametrize(
    "config", [{"trackers": TrackerConfig(max_ignored_packets=4)}], indirect=True
)
@pytest.mark.limits
async def test_udp_junk_is_limited(config):
    """An announce fails after too many packets that aren't its answer"""
    async with await anyio.create_udp_socket(local_host="127.0.0.1") as fake:
        url = f"udp://127.0.0.1:{fake.extra(SocketAttribute.local_port)}/announce"

        async def tracker() -> None:
            """Answer the connect just inside the limit, and the announce just past it"""
            for action, body in [(0, struct.pack(">Q", 7)), (1, struct.pack(">III", 60, 0, 0))]:
                packet, addr = await fake.receive()
                (txid,) = struct.unpack(">I", packet[12:16])
                for _ in range(4 + action):
                    await fake.sendto(struct.pack(">II", action, txid ^ 1) + body, *addr)
                await fake.sendto(struct.pack(">II", action, txid) + body, *addr)

        async with anyio.create_task_group() as tg:
            tg.start_soon(tracker)
            with pytest.raises(TrackerError, match="invalid packets"):
                await announce(url, REQUEST, config=config)


@pytest.mark.parametrize(
    "url",
    [
        "http://tracker.example/announce",
        "https://tracker.example:8443/announce?passkey=abc",
        "udp://tracker.example:6969/announce",
        "http://127.0.0.1/announce",
        "http://[::1]:8000/announce",
        "http://trackér.example/announce",
    ],
)
@pytest.mark.validation
def test_url_ok(url):
    TrackerUrl.parse(url)


@pytest.mark.parametrize(
    "url",
    [
        "",
        "ftp://tracker.example/announce",
        "wss://tracker.example/announce",
        # UDP trackers have no default port
        "udp://tracker.example/announce",
        "http://tracker.example:0/announce",
        "http://tracker.example:65536/announce",
        "http:///announce",
        "http://tr_cker example/announce",
        "http://tracker.example/an nounce",
        "http://tracker.example/announce\r\nX-Injected: 1",
        "http://[::1/announce",
        "http://tr_cker.example/announce",
    ],
)
@pytest.mark.validation
def test_url_bad(url):
    with pytest.raises(BadTrackerUrl):
        TrackerUrl.parse(url)


@pytest.mark.parametrize("status", [200, 204, 301, 404, 500])
@tracker_names
@pytest.mark.validation
async def test_only_http_200_is_an_answer(status, names):
    answer = MagicMock(httpx.Response, status_code=status, headers={}, has_redirect_location=False)
    answer.aiter_raw.return_value.__aiter__.return_value = [
        b"d8:intervali60e5:peers6:\x7f\x00\x00\x01\x1a\xe1e"
    ]
    http = MagicMock(httpx.AsyncClient)
    http.send.return_value = answer
    url = "http://tracker.example/announce"
    if status == 200:
        response = await announce(url, REQUEST, config=Config(), http=http)
        assert response == AnnounceResponse(60, [Addr.parse("127.0.0.1", 6881)])
    else:
        with pytest.raises(TrackerError):
            await announce(url, REQUEST, config=Config(), http=http)


@pytest.mark.parametrize("gzipped", [False, True])
@tracker_names
@pytest.mark.limits
async def test_http_answer_size(gzipped, names):
    """An HTTP tracker's answer is limited in size, after unpacking it if it's gzipped"""
    peers = bytes([127, 0, 0, 1, 0x1A, 0xE1]) * 100
    body = b"d8:intervali60e5:peers600:" + peers + b"e"
    headers = {"Content-Encoding": "gzip"} if gzipped else {}
    answer = MagicMock(
        httpx.Response, status_code=200, headers=headers, has_redirect_location=False
    )
    answer.aiter_raw.return_value.__aiter__.return_value = [
        gzip.compress(body) if gzipped else body
    ]
    http = MagicMock(httpx.AsyncClient)
    http.send.return_value = answer
    url = "http://tracker.example/announce"
    config = Config(trackers=TrackerConfig(max_response_size=len(body)))
    response = await announce(url, REQUEST, config=config, http=http)
    # and only as many peers as we asked for are read from it
    assert response == AnnounceResponse(60, [Addr.parse("127.0.0.1", 6881)] * REQUEST.numwant)
    config = Config(trackers=TrackerConfig(max_response_size=len(body) - 1))
    with pytest.raises(TrackerError):
        await announce(url, REQUEST, config=config, http=http)


@tracker_names
@pytest.mark.limits
async def test_http_unknown_encoding(names):
    answer = MagicMock(
        httpx.Response,
        status_code=200,
        headers={"Content-Encoding": "br"},
        has_redirect_location=False,
    )
    answer.aiter_raw.return_value.__aiter__.return_value = [b"d8:intervali60e5:peers0:e"]
    http = MagicMock(httpx.AsyncClient)
    http.send.return_value = answer
    with pytest.raises(TrackerError):
        await announce("http://tracker.example/announce", REQUEST, config=Config(), http=http)


@tracker_names
@pytest.mark.limits
async def test_http_redirects(names):
    """Redirects are followed up to the limit, without reading their bodies"""
    moved = {"Location": "http://moved.example/announce"}
    redirect = MagicMock(httpx.Response, status_code=301, headers=moved, has_redirect_location=True)
    answer = MagicMock(httpx.Response, status_code=200, headers={}, has_redirect_location=False)
    answer.aiter_raw.return_value.__aiter__.return_value = [b"d8:intervali60e5:peers0:e"]
    http = MagicMock(httpx.AsyncClient)
    url = "http://tracker.example/announce"
    config = Config(trackers=TrackerConfig(max_redirects=2))

    http.send.side_effect = [redirect, redirect, answer]
    assert await announce(url, REQUEST, config=config, http=http) == AnnounceResponse(60, [])
    assert http.build_request.call_args.kwargs["headers"]["Host"] == "moved.example:80"
    redirect.aiter_raw.assert_not_called()

    http.send.side_effect = [redirect, redirect, redirect, answer]
    with pytest.raises(TrackerError):
        await announce(url, REQUEST, config=config, http=http)


@pytest.mark.parametrize(
    "moved_to", ["http://tracker.example:0/announce", "http://inside.example/admin"]
)
@tracker_names
@pytest.mark.validation
async def test_http_redirect_checked(moved_to, names):
    """A redirect to a url we wouldn't announce to isn't followed"""
    moved = {"Location": moved_to}
    redirect = MagicMock(httpx.Response, status_code=301, headers=moved, has_redirect_location=True)
    http = MagicMock(httpx.AsyncClient)
    http.send.return_value = redirect
    with pytest.raises(TrackerError):
        await announce("http://tracker.example/announce", REQUEST, config=Config(), http=http)
    http.send.assert_called_once()


@pytest.mark.parametrize(
    ("url", "allowed"),
    [
        ("http://127.0.0.1/announce", True),
        ("http://127.0.0.1/announce.php?passkey=abc", True),
        ("http://tracker.example/x?passkey=abc", True),
        ("http://127.0.0.1/admin", False),
        ("http://inside.example/admin", False),
        ("http://127.0.0.1/announce/../admin", False),
        ("http://127.0.0.1/announce%2F..%2Fadmin", False),
        ("http://224.0.0.1/announce", False),
        ("udp://224.0.0.1:6969/announce", False),
        ("http://169.254.169.254/latest/meta-data/", False),
        ("http://169.254.169.254/announce", False),
    ],
)
@tracker_names
@pytest.mark.network_policy
async def test_blocked_tracker_addresses(url, allowed, names):
    """
    Like libtorrent, we don't announce to blocked addresses,
    or to this machine unless the path is ``/announce``
    """
    answer = MagicMock(httpx.Response, status_code=200, headers={}, has_redirect_location=False)
    answer.aiter_raw.return_value.__aiter__.return_value = [b"d8:intervali60e5:peers0:e"]
    http = MagicMock(httpx.AsyncClient)
    http.send.return_value = answer
    if allowed:
        assert await announce(url, REQUEST, config=Config(), http=http) == AnnounceResponse(60, [])
    else:
        with pytest.raises(TrackerError):
            await announce(url, REQUEST, config=Config(), http=http)
        http.send.assert_not_called()


@tracker_names
@pytest.mark.network_policy
async def test_redirects_dont_change_announce_arguments(names):
    """
    A tracker url or a redirect can add arguments to an announce, like a passkey,
    but not set ours, so nobody can make us announce something else to someone else
    """
    moved = {"Location": "http://moved.example/announce?token=t&info_hash=%00"}
    redirect = MagicMock(httpx.Response, status_code=301, headers=moved, has_redirect_location=True)
    answer = MagicMock(httpx.Response, status_code=200, headers={}, has_redirect_location=False)
    answer.aiter_raw.return_value.__aiter__.return_value = [b"d8:intervali60e5:peers0:e"]
    http = MagicMock(httpx.AsyncClient)
    http.send.side_effect = [redirect, answer]
    url = "http://tracker.example/announce?passkey=p&info_hash=%01&peer%5Fid=x"
    assert await announce(url, REQUEST, config=Config(), http=http) == AnnounceResponse(60, [])
    ours = (
        f"info_hash={'%00' * 20}&peer_id={'%00' * 20}"
        "&port=1&uploaded=0&downloaded=0&left=0&compact=1&numwant=50"
    )
    assert [call.args[1] for call in http.build_request.call_args_list] == [
        f"http://10.0.0.1:80/announce?passkey=p&{ours}",
        f"http://10.0.0.2:80/announce?token=t&{ours}",
    ]


@tracker_names
@pytest.mark.network_policy
async def test_http_announces_go_to_the_checked_address(names):
    """
    An announce goes to the address we checked, rather than the name being looked up again,
    which could give another one. The name is in the Host header and TLS, as a redirect
    relative to the url keeps it.
    """
    moved = {"Location": "/moved"}
    redirect = MagicMock(httpx.Response, status_code=302, headers=moved, has_redirect_location=True)
    answer = MagicMock(httpx.Response, status_code=200, headers={}, has_redirect_location=False)
    answer.aiter_raw.return_value.__aiter__.return_value = [b"d8:intervali60e5:peers0:e"]
    http = MagicMock(httpx.AsyncClient)
    http.send.side_effect = [redirect, answer]
    url = "https://tracker.example/announce"
    assert await announce(url, REQUEST, config=Config(), http=http) == AnnounceResponse(60, [])
    sent = [(call.args[1], call.kwargs) for call in http.build_request.call_args_list]
    assert [url.split("?")[0] for url, _ in sent] == [
        "https://10.0.0.1:443/announce",
        "https://10.0.0.1:443/moved",
    ]
    for _, kwargs in sent:
        assert kwargs["headers"]["Host"] == "tracker.example:443"
        assert kwargs["extensions"] == {"sni_hostname": "tracker.example"}
