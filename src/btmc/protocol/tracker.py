"""Announcing to trackers, one call at a time"""

import contextlib
import secrets
import socket
import zlib
from urllib.parse import urlsplit

import anyio
import httpx
from anyio.abc import ConnectedUDPSocket, SocketAttribute

from btmc.config import Config, TrackerConfig
from btmc.exceptions import TrackerError, TrackerRefused
from btmc.protocol.messages import (
    AnnounceRequest,
    AnnounceResponse,
    Connect,
    Connected,
    TrackerFailure,
    UDPResponse,
    decode_http,
    decode_udp,
)
from btmc.types import parse_addr

_DEFAULT_PORTS = {"http": 80, "https": 443}
"""Ports of trackers whose url doesn't say. UDP tracker urls have to."""


def check_url(url: str) -> None:
    """
    Raise TrackerError if a tracker url is one we can't announce to:
    not HTTP(S) or UDP, with spaces or control characters, or without a valid host and port.
    Like libtorrent's ``is_valid_tracker_url``.
    """
    if any(c <= " " or c == "\x7f" for c in url):
        raise TrackerError("url has spaces or control characters")
    try:
        parts = urlsplit(url)
        if parts.scheme not in ("http", "https", "udp"):
            raise TrackerError("only HTTP and UDP trackers are supported")
        port = _DEFAULT_PORTS.get(parts.scheme, 0) if parts.port is None else parts.port
        parse_addr((parts.hostname or "", port))
    except ValueError as e:
        raise TrackerError(f"bad tracker url: {e}") from e


async def announce(
    url: str,
    request: AnnounceRequest,
    *,
    config: Config,
    http: httpx.AsyncClient | None = None,
) -> AnnounceResponse:
    """
    Announce to an HTTP(S) or UDP tracker.

    Each request is sent once. Trying again is up to the caller, which knows how the tracker
    has been doing. Anything that goes wrong, including the tracker not answering within
    :attr:`.TrackerConfig.announce_timeout`, raises a :class:`.TrackerError`,
    or a :class:`.TrackerRefused` if the tracker answered but refused the announce.

    Args:
        url: the tracker's announce url
        request: what to announce
        config: the timeout
        http: an HTTP client to reuse between announces. Without one, each announce makes its own.
    """
    check_url(url)
    try:
        with anyio.fail_after(config.trackers.announce_timeout):
            if url.startswith("udp://"):
                return await _udp_announce(url, request, config.trackers.max_ignored_packets)
            return await _http_announce(url, request, http, config.trackers)
    except (httpx.HTTPError, OSError) as e:
        raise TrackerError(f"announce to {url} failed: {e!r}") from e


async def _http_announce(
    url: str, request: AnnounceRequest, http: httpx.AsyncClient | None, config: TrackerConfig
) -> AnnounceResponse:
    sep = "&" if "?" in url else "?"
    max_response = config.max_response_size
    async with contextlib.AsyncExitStack() as stack:
        if http is None:
            http = await stack.enter_async_context(httpx.AsyncClient())
        # the whole announce has one timeout, in announce.
        # httpx would unpack any encoding whole, so we only take gzip, and unpack it ourselves
        # in order to avoid getting zip bombed by trackers
        sending = http.build_request(
            "GET",
            f"{url}{sep}{request.to_http()}",
            headers={"Accept-Encoding": "gzip"},
            timeout=None,
        )
        # httpx also decodes a redirect's whole body when it follows one
        for _ in range(config.max_redirects + 1):
            response = await http.send(sending, stream=True, follow_redirects=False)
            stack.push_async_callback(response.aclose)
            if response.next_request is None:
                break
            sending = response.next_request
            check_url(str(sending.url))
        else:
            raise TrackerError(f"tracker redirected more than {config.max_redirects} times")
        # like libtorrent, nothing but a 200 counts as an answer
        if response.status_code != 200:
            raise TrackerError(f"tracker answered with HTTP {response.status_code}")
        match response.headers.get("Content-Encoding", "identity").lower():
            case "identity":
                unzip = None
            case "gzip" | "x-gzip":
                unzip = zlib.decompressobj(16 + zlib.MAX_WBITS)
            case encoding:
                raise TrackerError(f"tracker answered in an encoding we didn't ask for: {encoding}")

        # httpcore iterates in 64KiB chunks
        body = bytearray()
        async for chunk in response.aiter_raw():
            if unzip is not None:
                chunk = unzip.decompress(chunk, max_response + 1 - len(body))
            body += chunk
            if len(body) > max_response:
                raise TrackerError(f"tracker's answer is over {max_response} bytes")
            # anything after the end of the gzip stream would pile up unread
            if unzip is not None and unzip.eof:
                break
    match decode_http(bytes(body)):
        case TrackerFailure(reason=reason):
            raise TrackerRefused(reason)
        case AnnounceResponse() as announced:
            return announced


async def _udp_announce(url: str, request: AnnounceRequest, max_ignored: int) -> AnnounceResponse:
    """BEP 15, for a url :func:`.check_url` passed, so it has a host and port"""
    parts = urlsplit(url)
    assert parts.hostname is not None and parts.port is not None
    async with await anyio.create_connected_udp_socket(parts.hostname, parts.port) as sock:
        ipv6 = sock.extra(SocketAttribute.family) == socket.AF_INET6
        txid = secrets.randbits(32)
        connect = Connect().to_udp(txid)
        connected = await _udp_call(sock, txid, connect, Connected, ipv6, max_ignored)
        txid = secrets.randbits(32)
        packet = request.to_udp(connected.connection_id, txid)
        return await _udp_call(sock, txid, packet, AnnounceResponse, ipv6, max_ignored)


async def _udp_call[R: UDPResponse](
    sock: ConnectedUDPSocket,
    transaction_id: int,
    packet: bytes,
    expect: type[R],
    ipv6: bool,
    max_ignored: int,
) -> R:
    """
    Send a request once, and wait for its answer.
    Process up to `max_ignored` packets, so a malicious tracker doesn't burn CPU.
    FIXME: Waits forever if no answer comes, so it must be called under a timeout,
    like the one around the whole announce in :func:`.announce`.
    """
    await sock.send(packet)
    for _ in range(max_ignored + 1):
        try:
            answered, response = decode_udp(await sock.receive(), ipv6)
        except TrackerError:
            continue
        if answered != transaction_id:
            continue
        if isinstance(response, TrackerFailure):
            raise TrackerRefused(response.reason)
        if isinstance(response, expect):
            return response
    raise TrackerError(f"tracker sent over {max_ignored} invalid packets")
