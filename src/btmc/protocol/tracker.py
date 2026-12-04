"""Announcing to trackers, one call at a time"""

import contextlib
import re
import secrets
import socket
import zlib
from urllib.parse import urljoin

import anyio
import httpx
from anyio.abc import ConnectedUDPSocket, SocketAttribute

from btmc.config import Config
from btmc.exceptions import BadTrackerUrl, TrackerError, TrackerRefused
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
from btmc.types import ResolvedTrackerUrl, TrackerScheme, TrackerUrl

_LOOPBACK_PATH = re.compile(r"/announce[^/\\%]*")
"""
The path an HTTP tracker on this machine has to have, like libtorrent's,
so whatever listens there only ever gets what looks like an announce
"""


def _check(tracker: ResolvedTrackerUrl, config: Config) -> None:
    """
    Raise TrackerError if a tracker is somewhere we don't announce to, like libtorrent:
    an address in :attr:`.ClientConfig.ip_blocklist`, or this machine for an HTTP url
    whose path isn't ``/announce`` (its ``ssrf_mitigation``)
    """
    if any(tracker.ip.ip in net for net in config.client.ip_blocklist):
        raise BadTrackerUrl(f"tracker is at a blocked address, {tracker.ip}")
    if (
        tracker.ip.ip.is_loopback
        and tracker.scheme is not TrackerScheme.UDP
        and not _LOOPBACK_PATH.fullmatch(tracker.path)
    ):
        raise BadTrackerUrl("a tracker on this machine has to be at /announce")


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
        config: the timeout, limits and blocklist
        http: an HTTP client to reuse between announces. Without one, each announce makes its own.
    """
    try:
        with anyio.fail_after(config.trackers.announce_timeout):
            tracker = TrackerUrl.parse(url)
            if tracker.scheme is TrackerScheme.UDP:
                return await _udp_announce(tracker, request, config)
            return await _http_announce(tracker, request, http, config)
    except (httpx.HTTPError, OSError) as e:
        raise TrackerError(f"announce to {url} failed: {e!r}") from e


async def _http_announce(
    url: TrackerUrl, request: AnnounceRequest, http: httpx.AsyncClient | None, config: Config
) -> AnnounceResponse:
    max_redirects = config.trackers.max_redirects
    max_response = config.trackers.max_response_size
    async with contextlib.AsyncExitStack() as stack:
        if http is None:
            http = await stack.enter_async_context(httpx.AsyncClient())
        # httpx also decodes a redirect's whole body when it follows one, so we follow them here
        for _ in range(max_redirects + 1):
            tracker = await url.resolve()
            _check(tracker, config)
            sending = request.to_http(tracker, http)
            response = await http.send(sending, stream=True, follow_redirects=False)
            stack.push_async_callback(response.aclose)
            if not response.has_redirect_location:
                break
            # against the url with its name: httpx would join it to the address we sent to
            url = TrackerUrl.parse(urljoin(str(url), response.headers["Location"]))
        else:
            raise TrackerError(f"tracker redirected more than {max_redirects} times")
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
    match decode_http(bytes(body), request.numwant):
        case TrackerFailure(reason=reason):
            raise TrackerRefused(reason)
        case AnnounceResponse() as announced:
            return announced


async def _udp_announce(
    url: TrackerUrl, request: AnnounceRequest, config: Config
) -> AnnounceResponse:
    """BEP 15"""
    tracker = await url.resolve()
    _check(tracker, config)
    max_ignored = config.trackers.max_ignored_packets
    async with await anyio.create_connected_udp_socket(str(tracker.ip.ip), tracker.ip.port) as sock:
        ipv6 = sock.extra(SocketAttribute.family) == socket.AF_INET6
        txid = secrets.randbits(32)
        connect = Connect().to_udp(txid)
        connected = await _udp_call(
            sock, txid, connect, Connected, ipv6, max_ignored, request.numwant
        )
        txid = secrets.randbits(32)
        packet = request.to_udp(connected.connection_id, txid)
        return await _udp_call(
            sock, txid, packet, AnnounceResponse, ipv6, max_ignored, request.numwant
        )


async def _udp_call[R: UDPResponse](
    sock: ConnectedUDPSocket,
    transaction_id: int,
    packet: bytes,
    expect: type[R],
    ipv6: bool,
    max_ignored: int,
    max_peers: int,
) -> R:
    """
    Send a request once, and wait for its answer.
    Process up to `max_ignored` packets, so a malicious tracker doesn't burn CPU,
    reading at most `max_peers` peers from each.
    FIXME: Waits forever if no answer comes, so it must be called under a timeout,
    like the one around the whole announce in :func:`.announce`.
    """
    await sock.send(packet)
    for _ in range(max_ignored + 1):
        try:
            answered, response = decode_udp(await sock.receive(), ipv6, max_peers)
        except TrackerError:
            continue
        if answered != transaction_id:
            continue
        if isinstance(response, TrackerFailure):
            raise TrackerRefused(response.reason)
        if isinstance(response, expect):
            return response
    raise TrackerError(f"tracker sent over {max_ignored} invalid packets")
