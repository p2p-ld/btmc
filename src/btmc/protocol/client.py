"""Coordinating many torrents"""

import asyncio
import contextlib
import ipaddress
import os
from collections import Counter
from collections.abc import Iterable, Sequence
from enum import StrEnum, auto
from ipaddress import IPv4Address, IPv6Address
from pathlib import Path
from typing import Any, Literal, cast

import anyio
import httpx
from anyio.abc import IPSockAddrType, SocketAttribute, SocketListener, TaskGroup, TaskStatus
from anyio.streams.buffered import BufferedByteStream
from torrent_models import Torrent

from btmc import system
from btmc.config import Config
from btmc.exceptions import RESOURCE_ERRORS, ClientError, ConnectedToOurselves, PeerError
from btmc.logging import init_logger
from btmc.protocol.events import Event, Stateful
from btmc.protocol.messages import Bitfield, Handshake
from btmc.protocol.peer import CONNECTION_ERRORS
from btmc.protocol.shared import Shared
from btmc.protocol.torrent import TorrentHandle
from btmc.types import Addr, AnyAddr, PieceIndex
from btmc.utils import torrent_name, wire_hash

PEER_ID_PREFIX = b"-SC0001-"
"""The start of our peer id, which tells peers what client we are"""


class ClientState(StrEnum):
    """What a client is doing"""

    STOPPED = auto()
    """Not running: not started yet, stopped, or failed to start"""
    STARTING = auto()
    """Opening what it needs, see :meth:`.Client.start`"""
    RUNNING = auto()
    """Fetching torrents"""
    STOPPING = auto()
    """Stopping its torrents, and closing what it opened"""


type ClientEvent = Literal[Event.ADDED, Event.REMOVED]
"""What callbacks can be added for, apart from states, see :class:`.Event`"""


class Client(Stateful[ClientState, ClientEvent]):
    """
    Fetches pieces of many torrents, each a :class:`.TorrentHandle`.

    The client only coordinates: it keeps track of the torrents, gives them
    what they have in common in a :class:`.Shared` (who we are, the HTTP client,
    limits, banned peers and tracker backoffs), saves and loads what should outlast it,
    and hands each incoming connection to its torrent.

    Use it with ``async with``, or call :meth:`.start` and later :meth:`.stop`,
    from any task. A stopped client can be started again, without the torrents it had.
    Add torrents with :meth:`.add`, then :meth:`.fetch` pieces or :meth:`.read` bytes of files
    from them, as many times as needed, from as many tasks as needed.
    Adding a torrent that's already there returns the same one,
    so different jobs can share a client without coordinating.

    Args:
        config: settings, including where torrents go, :attr:`.PathConfig.download_dir`.
            See :meth:`.Config.from_toml`
    """

    def __init__(self, *, config: Config | None = None):
        self.config = config or Config()
        self.peer_id = PEER_ID_PREFIX + os.urandom(20 - len(PEER_ID_PREFIX))
        self._torrents: set[TorrentHandle] = set()
        self._by_hash: dict[bytes, TorrentHandle] = {}
        """info hash, see :func:`.wire_hash` -> torrent. Hybrids are in here twice."""
        self._shared: Shared | None = None
        self._handshaking_per_ip: Counter[IPv4Address | IPv6Address] = Counter()
        """Incoming connections waiting for their handshake, by IP address"""
        self._tg: TaskGroup | None = None
        self._task: asyncio.Task[None] | None = None
        """The task the client runs in, see :meth:`.start`"""
        self._log = init_logger("protocol.client", self.config)
        super().__init__(ClientState.STOPPED, ClientEvent)

    async def __aenter__(self) -> "Client":
        await self.start()
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.stop()

    async def start(self) -> None:
        """
        Make room for the files the client can have open, open the HTTP client,
        start listening if we do, and load saved state, returning once the client is running.
        Raises RuntimeError if it isn't stopped, and ClientError if the system won't allow
        as many open files as the client is configured for.
        """
        if self.state is not ClientState.STOPPED:
            raise RuntimeError(f"a client can only be started while it's stopped, not {self.state}")
        self._set_state(ClientState.STARTING)
        # what start opens has to be closed in the same task, so the client runs in a task
        # of its own, and start and stop can be called from any task
        # resolved by _run once the client is running, or failed with what stopped it starting
        ready: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._task = asyncio.create_task(self._run(ready))
        try:
            await ready
        except BaseException:
            # a caller cancelled while it starts leaves it to stop once it has
            if self.state is ClientState.STARTING:
                self._set_state(ClientState.STOPPING)
            raise

    async def stop(self) -> None:
        """
        Stop every torrent, save state, and close everything :meth:`.start` opened.
        Raises whatever the client stopped running with, if anything.
        Does nothing if the client was never started.
        """
        if self._task is None:
            return
        if self.state in (ClientState.STARTING, ClientState.RUNNING):
            self._set_state(ClientState.STOPPING)
        # so a caller that stops waiting doesn't cancel the client partway through stopping
        await asyncio.shield(self._task)

    async def _run(self, ready: asyncio.Future) -> None:
        try:
            self._raise_max_file_descriptors()
            async with contextlib.AsyncExitStack() as stack:
                # start listeners
                http = await stack.enter_async_context(httpx.AsyncClient())
                port = self.config.client.port
                listener = None
                if self.config.client.listen_host is not None:
                    listener = await anyio.create_tcp_listener(
                        local_host=self.config.client.listen_host, local_port=port
                    )
                    stack.push_async_callback(listener.aclose)
                    port = listener.extra(SocketAttribute.local_port)

                # create shared state
                self._shared = Shared(self.config, self.peer_id, port=port, http=http)
                state_file = self.config.paths.state_file
                if state_file is not None:
                    await anyio.to_thread.run_sync(self._shared.load, state_file)
                    stack.push_async_callback(self._save_state, state_file)

                # run them torrents
                async with anyio.create_task_group() as tg:
                    self._tg = tg
                    # one for each address, like IPv4 and IPv6 for a host name
                    for each in listener.listeners if listener is not None else []:
                        assert isinstance(each, SocketListener)
                        tg.start_soon(self._serve, each, tg)
                    # stopping already if start's caller was cancelled, or stop was called
                    if self.state is ClientState.STARTING:
                        self._set_state(ClientState.RUNNING)
                    if not ready.done():
                        ready.set_result(None)
                    await self.wait_state(ClientState.STOPPING)

                    # closing...
                    with anyio.CancelScope(shield=True):
                        async with anyio.create_task_group() as stopping:
                            for t in list(self._torrents):
                                stopping.start_soon(t.stop)
                    tg.cancel_scope.cancel()
        except BaseException as e:
            if ready.done():
                raise
            # a failure to start goes to start's caller, and nobody waits on this task after that,
            # but cancellations still have to end it
            ready.set_exception(e)
            if not isinstance(e, Exception):
                raise
        finally:
            self._tg = None
            self._set_state(ClientState.STOPPED)

    @property
    def running(self) -> bool:
        """Whether the client has started, and isn't stopping or stopped"""
        return self.state is ClientState.RUNNING

    async def _save_state(self, path: Path) -> None:
        assert self._shared is not None
        # even if we're closing because the caller was cancelled
        with anyio.CancelScope(shield=True):
            await anyio.to_thread.run_sync(self._shared.save, path)

    @property
    def port(self) -> int:
        """The port we announce, which is the one we listen on, if we do"""
        assert self._shared is not None
        return self._shared.port

    # ---- torrents ----

    @property
    def torrents(self) -> list[TorrentHandle]:
        return list(self._torrents)

    def add(
        self,
        torrent: Torrent[Any],
        root: Path | None = None,
        *,
        trackers: list[list[str]] | None = None,
        known_peers: Sequence[AnyAddr] = (),
    ) -> TorrentHandle:
        """
        Add a torrent and start fetching from it, or get it if it's already been added.

        Args:
            torrent: the torrent
            root: download directory, defaults to a directory named by its info hash
                in the config's :attr:`.PathConfig.download_dir`
            trackers: tracker tiers to use instead of the torrent's own
            known_peers: peers to connect to without asking a tracker. Host names are looked up.

        Raises ClientError if its pieces are bigger than :attr:`.TorrentConfig.max_buffered_bytes`,
        since none of them could ever be fetched.
        """
        if not self.running:
            raise RuntimeError("the client isn't running")
        assert self._tg is not None and self._shared is not None
        existing = self.get(torrent_name(torrent))
        if existing is not None:
            return existing
        if torrent.info.piece_length > self.config.torrents.max_buffered_bytes:
            raise ClientError(
                f"the pieces of {torrent_name(torrent)} are {torrent.info.piece_length} bytes, "
                "more than torrents.max_buffered_bytes"
            )
        if root is None:
            root = self.config.paths.download_dir / torrent_name(torrent)
        t = TorrentHandle(torrent, root, self._shared, trackers=trackers, known_peers=known_peers)
        self._torrents.add(t)
        for info_hash in t.info_hashes:
            self._by_hash[info_hash] = t
        self._tg.start_soon(self._run_torrent, t)
        self._call(Event.ADDED, t)
        return t

    def get(self, info_hash: str | bytes) -> TorrentHandle | None:
        """A torrent by any of its info hashes, see :func:`.wire_hash`"""
        return self._by_hash.get(wire_hash(info_hash))

    async def remove(self, info_hash: str | bytes) -> None:
        """Stop fetching a torrent and forget it. What was fetched stays on disk."""
        t = self.get(info_hash)
        if t is not None:
            await t.stop()
            self._forget(t)

    async def _run_torrent(self, t: TorrentHandle) -> None:
        try:
            await t.run()
        except Exception:
            self._log.exception("%s stopped, because something went wrong", t.name)
        finally:
            self._forget(t)

    def _forget(self, t: TorrentHandle) -> None:
        # removing a torrent forgets it, and so does it stopping running afterwards
        if t not in self._torrents:
            return
        self._torrents.discard(t)
        for info_hash in t.info_hashes:
            if self._by_hash.get(info_hash) is t:
                del self._by_hash[info_hash]
        self._call(Event.REMOVED, t)

    # ---- fetching ----

    def want(self, t: TorrentHandle, pieces: Iterable[PieceIndex] | None = None) -> None:
        """See :meth:`.TorrentHandle.want`"""
        t.want(pieces)

    def have(self, t: TorrentHandle) -> Bitfield:
        """See :attr:`.TorrentHandle.have`"""
        return t.have

    async def fetch(
        self,
        t: TorrentHandle,
        pieces: Iterable[PieceIndex] | None = None,
        *,
        timeout: float | None = None,
    ) -> None:
        """See :meth:`.TorrentHandle.fetch`"""
        await t.fetch(pieces, timeout=timeout)

    async def read(self, t: TorrentHandle, path: str, start: int, end: int) -> bytes:
        """See :meth:`.TorrentHandle.read`"""
        return await t.read(path, start, end)

    async def fetch_file(self, t: TorrentHandle, path: str) -> Path:
        """See :meth:`.TorrentHandle.fetch_file`"""
        return await t.fetch_file(path)

    # ---- incoming connections ----

    async def _serve(self, listener: SocketListener, tg: TaskGroup) -> None:
        """
        Take incoming connections until the client stops, each in a task of its own.
        A connection that fails as it's accepted, like one reset as soon as it's made,
        is skipped. When we're out of what connections need, like file descriptors,
        we wait before accepting more with a growing delay
        see :attr:`.ClientConfig.accept_backoff`.
        """
        config = self.config.client
        delay = config.accept_backoff
        while True:
            try:
                await tg.start(self._incoming, listener)
            except OSError as e:
                if e.errno not in RESOURCE_ERRORS:
                    self._log.debug("couldn't accept a connection: %r", e)
                    continue
                self._log.warning("couldn't accept a connection, waiting %gs: %r", delay, e)
                await anyio.sleep(delay)
                delay = min(delay * 2, config.max_accept_backoff)
            else:
                delay = config.accept_backoff

    async def _incoming(
        self, listener: SocketListener, *, task_status: TaskStatus[None] = anyio.TASK_STATUS_IGNORED
    ) -> None:
        """
        Accept a connection, read its handshake, and hand it to its torrent,
        holding a place in :attr:`.Shared.handshaking` from before it's accepted until then.
        Connections from blocked addresses are closed without reading anything,
        and so are ones that were reset before we got to them, and ones from an address
        with :attr:`.PeerConfig.max_handshaking_per_ip` already waiting for their handshake.
        """
        assert self._shared is not None
        async with self._shared.handshaking:
            stream = await listener.accept()

            # receiving and starting the task status explicitly does a few things:
            # - this releases the parent caller of `start()` to continue,
            #   but *after* we have taken the connection from the handshaking limiter.
            #   together, this means we don't accept arbitrary numbers of connections,
            #   but also release the event loop promptly
            # - it partitions errors such that before started() they go to the parent caller,
            #   we need this to handle OSErrors that can be raised by accept()
            #   after started() they go to the task group, so we handle them all here.
            task_status.started()
            connection = BufferedByteStream(stream)
            accepted = False
            try:
                try:
                    remote = cast(IPSockAddrType, stream.extra(SocketAttribute.remote_address))
                except anyio.TypedAttributeLookupError:
                    # a connection that's been reset isn't connected to anything,
                    # so it has no address
                    self._log.debug("incoming connection was reset before it was read")
                    return
                addr = Addr(ipaddress.ip_address(remote[0]), remote[1])
                if self._shared.is_blocked(addr):
                    return
                if self._handshaking_per_ip[addr.ip] >= self.config.peers.max_handshaking_per_ip:
                    self._log.debug("too many connections from %s waiting to handshake", addr.ip)
                    return
                self._handshaking_per_ip[addr.ip] += 1
                try:
                    with anyio.fail_after(self.config.peers.handshake_timeout):
                        handshake = Handshake.decode(
                            await connection.receive_exactly(Handshake.LENGTH)
                        )
                finally:
                    self._handshaking_per_ip[addr.ip] -= 1
                    if not self._handshaking_per_ip[addr.ip]:
                        del self._handshaking_per_ip[addr.ip]
                t = self.get(handshake.info_hash)
                accepted = t is not None and t.accept_connection(connection, addr, handshake)
            except ConnectedToOurselves:
                # return a handshake to ourselves, so that the outgoing connection recognizes us,
                # and both ends of the connection close.
                with contextlib.suppress(*CONNECTION_ERRORS):
                    await connection.send(
                        Handshake(handshake.info_hash, self._shared.peer_id).encode()
                    )
            # the connection ending, the handshake timing out, or a bad handshake
            except (*CONNECTION_ERRORS, TimeoutError, PeerError) as e:
                self._log.debug("incoming connection failed: %r", e)
            except Exception:
                # one connection going wrong closes only it, in the finally, never the client
                self._log.exception("Unhandled exception handling an incoming connection")
            finally:
                # including when the client stops while we wait for the handshake
                if not accepted:
                    await anyio.aclose_forcefully(connection)

    def _raise_max_file_descriptors(self) -> None:
        needed = self.config.total_file_descriptors
        try:
            raised = system.raise_max_file_descriptors(needed)
        except (ValueError, OSError) as e:
            raise ClientError(
                f"the client can have {needed} files open, but the system won't allow it: "
                "lower connections.client, max_handshaking or max_open_files"
            ) from e
        if raised is not None:
            self._log.info("raised the limit on open files from %d to %d", *raised)
