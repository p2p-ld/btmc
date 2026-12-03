"""The torrent's own work: asking for pieces, and checking and storing them"""

import contextlib
import errno
import hashlib
import os
import shutil
from collections.abc import AsyncGenerator, Callable, Iterator, Sequence
from pathlib import Path
from unittest.mock import Mock

import anyio
import pytest
from torrent_models import Torrent
from torrent_models.types import FileItem
from torrent_models.types.v2 import V2PieceRange

from btmc import Config, TorrentState
from btmc.config import TorrentConfig
from btmc.exceptions import TorrentErrored, TorrentStopped
from btmc.protocol.messages import Bitfield
from btmc.protocol.picker import PieceState
from btmc.protocol.shared import Shared
from btmc.protocol.torrent import ReceivedPiece, SmartBan, TorrentStatus
from btmc.types import Addr, Block
from btmc.utils import torrent_name

OUR_ID = b"A" * 20
PEER = Addr.parse("10.0.0.1", 1)
OTHER = Addr.parse("10.0.0.2", 1)
B = 16384
"""Block size. The test torrents' pieces are two blocks."""


type MakeState = Callable[..., TorrentState]


@pytest.fixture
def make_state(tmp_path: Path) -> Iterator[MakeState]:
    """
    Makes torrents in ``tmp_path``, or another root. Running one closes its check queue
    when it stops, and the ones that never ran are closed after the test.
    """
    made: list[TorrentState] = []

    def make(
        torrent: Torrent, config: Config | None = None, root: Path | None = None
    ) -> TorrentState:
        shared = Shared(config or Config(), OUR_ID)
        root = root or tmp_path / torrent_name(torrent)
        t = TorrentState(torrent, root, shared, trackers=[])
        made.append(t)
        return t

    yield make
    for t in made:
        t._to_check.close()
        t._checks.close()


@contextlib.asynccontextmanager
async def running(t: TorrentState) -> AsyncGenerator[None]:
    """Run the torrent for the body of the block, then stop it"""
    async with anyio.create_task_group() as tg:
        tg.start_soon(t.run)
        yield
        await t.stop()


def arrive(t: TorrentState, index: int, data: bytes, senders: Sequence[Addr] = (PEER,)) -> None:
    """The blocks of a piece arrive, as if ``data`` were sent by ``senders``, a block each"""
    has = Bitfield.full(t.n_pieces)
    for i in range(len(data) // B):
        block = t.picker.pick(has)
        assert block is not None and block.piece == index
        sender = senders[i % len(senders)]
        t._block_arrived(block, data[block.begin : block.begin + block.length], sender)
    assert t.picker.piece_state(index) is PieceState.CHECKING


def picked_pieces(t: TorrentState, n: int) -> list[int]:
    has = Bitfield.full(t.n_pieces)
    return [block.piece for block in (t.picker.pick(has) for _ in range(n)) if block]


async def test_wanted_in_the_order_asked(make_state, torrent):
    """
    Pieces are fetched in the order they were first asked for,
    and stay wanted when the callers waiting for them are cancelled
    """
    t = make_state(torrent)
    async with anyio.create_task_group() as tg:
        tg.start_soon(t.fetch, [5, 6])
        tg.start_soon(t.fetch, [2, 1, 5])
        await anyio.wait_all_tasks_blocked()
        tg.cancel_scope.cancel()
    assert t.picker.n_wanted == 4
    assert picked_pieces(t, 8) == [5, 5, 6, 6, 2, 2, 1, 1]


async def test_want_everything_by_default(make_state, torrent):
    """Wanting without saying which pieces wants all of them, and an empty list wants none"""
    t = make_state(torrent)
    t.want([])
    assert t.picker.n_wanted == 0
    t.want()
    assert t.picker.n_wanted == t.n_pieces


async def test_good_piece(make_state, torrent, test_data):
    """A complete piece is checked and written, and whoever was waiting for it is done"""
    t = make_state(torrent)
    async with running(t):
        t.want([5])
        arrive(t, 5, torrent.layout.piece_range(5).read(test_data))
        await t.fetch([5])
    assert list(t.picker.have) == [5]
    assert t.downloaded == 2 * B
    assert t.picker.n_wanted == 0
    assert list(make_state(torrent).picker.have) == [5]


async def test_status(make_state, torrent):
    """
    A torrent is stopped until it runs. Without a resume file, it checks the disk,
    then runs until it's stopped, and its callbacks hear about each status it enters
    """
    t = make_state(torrent)
    entered: list[TorrentStatus] = []
    for status in TorrentStatus:
        t.add_callback(status, lambda t: entered.append(t.status))
    assert t.status is TorrentStatus.STOPPED
    async with running(t):
        await anyio.wait_all_tasks_blocked()
        assert t.status is TorrentStatus.RUNNING
    assert t.status is TorrentStatus.STOPPED
    assert entered == [
        TorrentStatus.CHECKING,
        TorrentStatus.RUNNING,
        TorrentStatus.STOPPING,
        TorrentStatus.STOPPED,
    ]
    assert t._error is None


async def test_stopping(make_state, torrent, monkeypatch):
    """
    Stopping tells whoever is waiting for pieces, then trackers, while it's stopping,
    and then it's stopped. A fetch after that fails too.
    """
    t = make_state(torrent)
    order: list[str] = []

    async def stop() -> None:
        await anyio.wait_all_tasks_blocked()
        order.append(f"trackers told while {t.status.value}")

    monkeypatch.setattr(t.swarm, "stop", stop)

    async def fetch() -> None:
        with pytest.raises(TorrentStopped):
            await t.fetch([5])
        order.append("fetch failed")

    async with anyio.create_task_group() as tg:
        tg.start_soon(t.run)
        tg.start_soon(fetch)
        await anyio.wait_all_tasks_blocked()
        await t.stop()
    assert order == ["fetch failed", "trackers told while stopping"]
    assert t.status is TorrentStatus.STOPPED
    with pytest.raises(TorrentStopped):
        await t.fetch([6])


async def test_swarm_stopping_stops_the_torrent(make_state, torrent):
    """
    If its swarm stops, the torrent can't fetch anything, so it stops too, the usual way,
    rather than staying running with nothing to fetch with
    """
    t = make_state(torrent)
    async with anyio.create_task_group() as tg:
        tg.start_soon(t.run)

        async def fetch() -> None:
            with pytest.raises(TorrentStopped):
                await t.fetch([5])

        tg.start_soon(fetch)
        await anyio.wait_all_tasks_blocked()
        await t.swarm.stop()
    assert t.status is TorrentStatus.STOPPED


async def test_stopped_before_running(make_state, torrent):
    """A torrent stopped before it runs stops as soon as it does, without checking the disk"""
    t = make_state(torrent)
    with anyio.fail_after(1):
        async with anyio.create_task_group() as tg:
            tg.start_soon(t.stop)
            await anyio.wait_all_tasks_blocked()
            await t.run()
    assert t.status is TorrentStatus.STOPPED
    assert t.store.load_have() is None


async def test_disk_error(make_state, torrent, test_data, monkeypatch):
    """
    A piece that can't be written stops the torrent. Running it raises why, and so does
    every fetch, now and later, and the ones waiting hear before trackers are told.
    Stopping it afterwards does nothing.
    """
    t = make_state(torrent)
    error = OSError(errno.ENOSPC, "No space left on device")

    async def full(*args: object) -> None:
        raise error

    t.store.write = full  # type: ignore[method-assign]
    errored = Mock()
    t.add_callback(TorrentStatus.ERRORED, errored)
    order: list[str] = []

    async def stop() -> None:
        await anyio.wait_all_tasks_blocked()
        order.append("trackers told")

    monkeypatch.setattr(t.swarm, "stop", stop)

    async def run() -> None:
        with pytest.raises(TorrentErrored) as ran:
            await t.run()
        assert ran.value.__cause__ is t._error

    async with anyio.create_task_group() as tg:
        tg.start_soon(run)
        t.want([5])
        arrive(t, 5, torrent.layout.piece_range(5).read(test_data))
        with pytest.raises(TorrentErrored) as raised:
            await t.fetch([5])
        order.append("fetch failed")
    assert order == ["fetch failed", "trackers told"]
    # kept whole, as the task groups raised it
    assert isinstance(t._error, ExceptionGroup)
    assert t._error.subgroup(lambda e: e is error) is not None
    assert raised.value.__cause__ is t._error
    assert "No space left on device" in str(raised.value)
    assert t.status is TorrentStatus.ERRORED
    errored.assert_called_once_with(t)
    with pytest.raises(TorrentErrored):
        await t.fetch([6])
    await t.stop()
    assert t.status is TorrentStatus.ERRORED


async def test_errors_from_several_tasks(make_state, torrent):
    """When several tasks fail at once, the message names every error, however they're nested"""
    t = make_state(torrent)
    full = OSError(errno.ENOSPC, "No space left on device")
    gone = FileNotFoundError("resume file")

    async def fail() -> None:
        raise ExceptionGroup("outer", [ExceptionGroup("inner", [full]), gone])

    t._check_loop = fail  # type: ignore[method-assign]
    with pytest.raises(TorrentErrored) as raised:
        await t.run()
    assert raised.value.__cause__ is t._error
    assert "No space left on device" in str(raised.value)
    assert "resume file" in str(raised.value)


@pytest.mark.limits
async def test_checks_wait_for_a_hashing_thread(make_state, torrent, test_data):
    """
    Checks take one of the hashing threads shared by every torrent,
    and pieces whose bits share a byte of the resume file are both saved
    """
    t = make_state(torrent, Config(torrents=TorrentConfig(hash_threads=1)))
    async with running(t):
        t.want([5, 6])
        async with t.shared.hashing:
            arrive(t, 5, torrent.layout.piece_range(5).read(test_data))
            arrive(t, 6, torrent.layout.piece_range(6).read(test_data))
            await anyio.wait_all_tasks_blocked()
            assert t.picker.piece_state(5) is PieceState.CHECKING
            assert t.picker.piece_state(6) is PieceState.CHECKING
        await t.fetch([5, 6])
    assert list(make_state(torrent).picker.have) == [5, 6]


@pytest.mark.limits
async def test_writes_wait_for_a_file(make_state, torrent, test_data):
    """
    Reading and writing torrents' files takes one of the open files shared by every torrent,
    so a piece that passes is written once there's one free
    """
    t = make_state(torrent, Config(torrents=TorrentConfig(max_open_files=1)))
    started = anyio.Event()
    t.add_callback(TorrentStatus.RUNNING, lambda _: started.set())
    async with running(t):
        await started.wait()
        t.want([5])
        async with t.shared.files:
            arrive(t, 5, torrent.layout.piece_range(5).read(test_data))
            with anyio.fail_after(1):
                while not t.shared.files.statistics().tasks_waiting:
                    await anyio.sleep(0.01)
            assert t.picker.piece_state(5) is PieceState.CHECKING
        await t.fetch([5])
    assert list(make_state(torrent).picker.have) == [5]


async def test_data_on_disk_is_checked(make_state, torrent, test_data):
    """
    Without a resume file, the data already on disk is checked, like files from another
    client, so the good pieces aren't fetched, and they start the resume file
    """
    t = make_state(torrent)
    shutil.copytree(test_data, t.store.root, dirs_exist_ok=True)
    piece = t.layout.piece_range(5)
    first = piece if isinstance(piece, V2PieceRange) else piece.ranges[0]
    with t.store.path(first.full_path).open("r+b") as f:
        f.seek(first.range_start)
        f.write(b"x")
    await t._check_disk()
    assert t.have.count() == t.n_pieces - 1
    assert t.picker.n_wanted == 0
    t.want()
    assert t.picker.n_wanted == 1
    assert 5 not in t.have
    assert t.downloaded == 0
    assert t.store.load_have() == t.have


async def test_resume_file_is_trusted(make_state, torrent, test_data):
    """With a resume file, the torrent has what it says, and what's on disk isn't checked"""
    t = make_state(torrent)
    await t.store.create_resume(Bitfield.from_pieces(t.n_pieces, [5]))
    shutil.copytree(test_data, t.store.root, dirs_exist_ok=True)
    t = make_state(torrent)
    checking = Mock()
    t.add_callback(TorrentStatus.CHECKING, checking)
    async with running(t):
        await anyio.wait_all_tasks_blocked()
    assert list(t.have) == [5]
    checking.assert_not_called()


@pytest.mark.confinement
async def test_resume_file_is_out_of_reach(make_state, torrent, state_dir):
    """The resume file is in the state directory, where no file in a torrent can reach it"""
    t = make_state(torrent)
    path = t.store.resume_path
    assert path.is_relative_to(state_dir)
    assert not path.is_relative_to(t.store.root)
    with pytest.raises(ValueError):
        t.store.path(os.path.relpath(path, t.store.root))


async def test_resume_file_for_each_root(make_state, torrent, test_data, tmp_path):
    """
    The same torrent fetched into another directory has its own resume file,
    so it doesn't get the first one's pieces, even when the data is there too
    """
    t = make_state(torrent)
    shutil.copytree(test_data, t.store.root, dirs_exist_ok=True)
    await t._check_disk()
    assert t.have.count() == t.n_pieces
    other_root = tmp_path / "other"
    shutil.copytree(test_data, other_root)
    other = make_state(torrent, root=other_root)
    assert other.store.resume_path != t.store.resume_path
    assert other.have.count() == 0
    assert make_state(torrent).have.count() == t.n_pieces


async def test_padding_isnt_fetched(make_state):
    """
    Padfiles at the end of a piece aren't asked for, and the piece still passes its check,
    without the padding being written. A piece that's all padding passes with nothing fetched.
    """
    a, b = os.urandom(B + 100), os.urandom(B)
    pad = 2 * B - len(a)
    data = a + bytes(pad) + bytes(2 * B) + b
    files = [
        FileItem(path=["a"], length=len(a)),
        FileItem.padfile(pad),
        FileItem.padfile(2 * B),
        FileItem(path=["b"], length=len(b)),
    ]
    hashes = [hashlib.sha1(data[i : i + 2 * B]).digest() for i in range(0, len(data), 2 * B)]
    info = {"name": "t", "piece length": 2 * B, "pieces": b"".join(hashes), "files": files}
    t = make_state(Torrent.model_validate({"info": info}))
    async with running(t):
        t.want([0, 1])
        has = Bitfield.full(t.n_pieces)
        blocks = [Block(0, 0, B), Block(0, B, 100)]
        assert [t.picker.pick(has) for _ in range(3)] == [*blocks, None]
        for block in blocks:
            t._block_arrived(block, data[block.begin : block.begin + block.length], PEER)
        await t.fetch([0, 1])
    assert t.downloaded == B + 100
    assert t.store.path("t/a").read_bytes() == a
    assert not t.store.path("t/.pad").exists()


@pytest.mark.bans
async def test_bad_piece_from_one_peer(make_state, torrent):
    """The peer is banned for every torrent, and the piece is open to fetch again"""
    t = make_state(torrent)
    t.want([5])
    arrive(t, 5, bytes(2 * B))
    await t._check(ReceivedPiece(5, t._blocks.pop(5)))
    assert t.hash_failures == 1
    assert t.shared.is_banned(PEER)
    assert t.picker.piece_state(5) is PieceState.OPEN


@pytest.mark.bans
async def test_bad_block_found_when_the_piece_passes(make_state, torrent, test_data):
    """
    When a piece from two peers fails, nobody is banned yet. Once it passes,
    the peer whose block was different is.
    """
    good = torrent.layout.piece_range(5).read(test_data)
    t = make_state(torrent)
    # running would make it, and passing pieces are saved in it
    await t.store.create_resume(t.have)
    t.want([5])
    arrive(t, 5, bytes(B) + good[B:], senders=[PEER, OTHER])
    await t._check(ReceivedPiece(5, t._blocks.pop(5)))
    assert t.hash_failures == 1
    assert not t.shared.is_banned(PEER) and not t.shared.is_banned(OTHER)
    arrive(t, 5, good, senders=[OTHER])
    await t._check(ReceivedPiece(5, t._blocks.pop(5)))
    assert 5 in t.have
    assert t.shared.is_banned(PEER)
    assert not t.shared.is_banned(OTHER)


# ---- smart ban ----

GOOD = b"g" * B
BAD = b"x" * B


def received(*blocks: tuple[bytes, Addr]) -> ReceivedPiece:
    """Piece 5, made of these blocks, in order"""
    return ReceivedPiece(5, {i * B: block for i, block in enumerate(blocks)})


@pytest.mark.bans
def test_smart_ban_one_sender():
    ban = SmartBan()
    assert ban.checked(received((BAD, PEER), (GOOD, PEER)), ok=False) == {PEER}


@pytest.mark.bans
def test_smart_ban_on_pass():
    """A peer whose block differs from the one in the piece that passed is to blame"""
    ban = SmartBan()
    assert ban.checked(received((BAD, PEER), (GOOD, OTHER)), ok=False) == set()
    assert ban.checked(received((GOOD, OTHER), (GOOD, OTHER)), ok=True) == {PEER}
    # and it's forgotten once the piece passes
    assert ban.checked(received((GOOD, OTHER), (GOOD, OTHER)), ok=True) == set()


@pytest.mark.bans
def test_smart_ban_same_block_changed():
    """A peer that sends the same block with different data is to blame"""
    ban = SmartBan()
    assert ban.checked(received((BAD, PEER), (GOOD, OTHER)), ok=False) == set()
    assert ban.checked(received((b"y" * B, PEER), (GOOD, OTHER)), ok=False) == {PEER}
