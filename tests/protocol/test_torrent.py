"""The torrent's own work: asking for pieces, and checking and storing them"""

import errno
import os
import shutil
from collections.abc import Sequence
from unittest.mock import AsyncMock, Mock

import anyio
import pytest
from torrent_models.types.v2 import BLOCK_SIZE as B
from torrent_models.types.v2 import V2PieceRange

from btmc import TorrentHandle
from btmc.config import TorrentConfig, TrackerConfig
from btmc.exceptions import TorrentErrored, TorrentStopped
from btmc.protocol.events import Event
from btmc.protocol.messages import Bitfield
from btmc.protocol.peer_picker import PeerSource
from btmc.protocol.piece_picker import PieceState
from btmc.protocol.shared import BanReason
from btmc.protocol.torrent import ReceivedPiece, TorrentState
from btmc.types import Addr, Block

PEER = Addr.parse("10.0.0.1", 1)
OTHER = Addr.parse("10.0.0.2", 1)


def arrive(t: TorrentHandle, index: int, data: bytes, senders: Sequence[Addr] = (PEER,)) -> None:
    """The blocks of a piece arrive, as if ``data`` were sent by ``senders``, a block each"""
    has = Bitfield.full(t.n_pieces)
    for i in range(len(data) // B):
        block = t.picker.pick(has, PEER)
        assert block is not None and block.piece == index
        sender = senders[i % len(senders)]
        t._block_arrived(block, data[block.begin : block.begin + block.length], sender)
    assert t.picker.piece_state(index) is PieceState.CHECKING


async def test_wanted_in_the_order_asked(new_torrent):
    """
    Pieces are fetched in the order they were first asked for,
    and stay wanted when the callers waiting for them are cancelled
    """
    for pieces in ([5, 6], [2, 1, 5]):
        with anyio.move_on_after(0):
            await new_torrent.fetch(pieces)
    assert new_torrent.picker.n_wanted == 4
    has = Bitfield.full(new_torrent.n_pieces)
    picked = [new_torrent.picker.pick(has, PEER) for _ in range(8)]
    assert [block.piece for block in picked if block] == [5, 5, 6, 6, 2, 2, 1, 1]


async def test_want_everything_by_default(new_torrent):
    """Wanting without saying which pieces wants all of them, and an empty list wants none"""
    new_torrent.want([])
    assert new_torrent.picker.n_wanted == 0
    new_torrent.want()
    assert new_torrent.picker.n_wanted == new_torrent.n_pieces


async def test_good_piece(torrent, torrent_model, test_data):
    """A complete piece is checked and written, and whoever was waiting for it is done"""
    torrent.want([5])
    arrive(torrent, 5, torrent_model.layout.piece_range(5).read(test_data))
    await torrent.fetch([5])
    assert list(torrent.picker.have) == [5]
    assert torrent.downloaded == 2 * B
    assert torrent.picker.n_wanted == 0
    assert list(torrent.store.load_have()) == [5]


async def test_state(new_torrent):
    """
    A torrent is stopped until it runs. Without a resume file, it checks the disk,
    then runs until it's stopped, and its callbacks hear about each state it enters
    """
    entered: list[TorrentState] = []
    for state in TorrentState:
        new_torrent.add_callback(state, lambda t: entered.append(t.state))
    assert new_torrent.state is TorrentState.STOPPED
    async with anyio.create_task_group() as tg:
        tg.start_soon(new_torrent.run)
        await new_torrent.wait_state(TorrentState.RUNNING)
        await new_torrent.stop()
    assert new_torrent.state is TorrentState.STOPPED
    assert entered == [
        TorrentState.CHECKING,
        TorrentState.RUNNING,
        TorrentState.STOPPING,
        TorrentState.STOPPED,
    ]
    assert new_torrent._error is None


async def test_stopping(torrent):
    """Stopping fails whoever is waiting for pieces, and then it's stopped, so fetches fail too"""
    async with anyio.create_task_group() as tg:
        tg.start_soon(torrent.stop)
        with pytest.raises(TorrentStopped):
            await torrent.fetch([5])
    assert torrent.state is TorrentState.STOPPED
    with pytest.raises(TorrentStopped):
        await torrent.fetch([6])


@pytest.mark.parametrize("new_torrent", [{"trackers": None}], indirect=True)
@pytest.mark.parametrize(
    "config", [{"trackers": TrackerConfig(stopped_timeout=0.5)}], indirect=True
)
async def test_stopping_doesnt_wait_for_trackers(torrent, tracker):
    """Whoever is waiting for pieces hears it's stopping before its trackers do"""
    torrent.want([5])
    # from each of the tracker's urls, for each info hash
    for _ in range(2 * len(torrent.info_hashes)):
        await tracker.next_event(torrent.shared.peer_id)
    tracker.unresponsive = True
    async with anyio.create_task_group() as tg:
        tg.start_soon(torrent.stop)
        with pytest.raises(TorrentStopped):
            await torrent.fetch([5])
        assert torrent.state is TorrentState.STOPPING


@pytest.mark.bans
async def test_banned_peers_are_forgotten(torrent):
    """
    While it runs, a peer banned by any torrent is forgotten by this one's peer picker,
    and once it's stopped, it stops hearing about bans
    """
    torrent.peer_picker.found([PEER], torrent.info_hashes[0], PeerSource.TRACKER)
    torrent.shared.ban(PEER, BanReason.BAD_DATA)
    assert PEER not in torrent.peer_picker._records
    await torrent.stop()
    assert torrent.peer_picker.banned not in torrent.shared._callbacks[Event.BAN]


@pytest.mark.bans
async def test_peer_picker_bans_are_shared(torrent):
    """A peer its peer picker bans is banned for every torrent"""
    torrent.peer_picker._call(Event.BAN, PEER, BanReason.MALFORMED_MESSAGE)
    assert torrent.shared.is_banned(PEER)


async def test_parole_reaches_the_piece_picker(new_torrent):
    """the piece picker and the peer picker get wired up correctly for handling parole"""
    new_torrent.peer_picker._call(Event.PAROLED, [PEER])
    assert PEER in new_torrent.picker._parole_pieces
    new_torrent.peer_picker._call(Event.PAROLE_ENDED, [PEER])
    assert PEER not in new_torrent.picker._parole_pieces


async def test_swarm_stopping_stops_the_torrent(torrent):
    """
    If its swarm stops, the torrent can't fetch anything, so it stops too, the usual way,
    rather than staying running with nothing to fetch with
    """
    async with anyio.create_task_group() as tg:
        tg.start_soon(torrent.swarm.stop)
        with pytest.raises(TorrentStopped):
            await torrent.fetch([5])
    await torrent.wait_state(TorrentState.STOPPED)


async def test_stopped_before_running(new_torrent):
    """A torrent stopped before it runs stops as soon as it does, without checking the disk"""
    await new_torrent.stop()
    with anyio.fail_after(1):
        await new_torrent.run()
    assert new_torrent.state is TorrentState.STOPPED
    assert new_torrent.store.load_have() is None


async def test_disk_error(new_torrent, torrent_model, test_data):
    """
    A piece that can't be written stops the torrent. Running it raises why, and so does
    every fetch after. Stopping it afterwards does nothing.
    """
    # a file where the torrent's directory goes, so its files can't be written
    (new_torrent.store.root / torrent_model.info.name).touch()
    data = torrent_model.layout.piece_range(5).read(test_data)
    new_torrent.want([5])
    new_torrent.add_callback(TorrentState.RUNNING, lambda t: arrive(t, 5, data))
    with pytest.raises(TorrentErrored) as ran:
        await new_torrent.run()
    # kept whole, as the task groups raised it
    assert ran.value.__cause__ is new_torrent._error
    assert isinstance(new_torrent._error, ExceptionGroup)
    assert new_torrent._error.subgroup(OSError) is not None
    assert new_torrent.state is TorrentState.ERRORED
    with pytest.raises(TorrentErrored) as raised:
        await new_torrent.fetch([5])
    assert raised.value.__cause__ is new_torrent._error
    await new_torrent.stop()
    assert new_torrent.state is TorrentState.ERRORED


async def test_errors_from_several_tasks(new_torrent, monkeypatch):
    """When several tasks fail at once, the message names every error, however they're nested"""
    full = OSError(errno.ENOSPC, "No space left on device")
    gone = FileNotFoundError("resume file")
    errors = ExceptionGroup("outer", [ExceptionGroup("inner", [full]), gone])
    monkeypatch.setattr(new_torrent, "_check_loop", AsyncMock(side_effect=errors))
    with pytest.raises(TorrentErrored) as raised:
        await new_torrent.run()
    assert raised.value.__cause__ is new_torrent._error
    assert "No space left on device" in str(raised.value)
    assert "resume file" in str(raised.value)


@pytest.mark.parametrize("config", [{"torrents": TorrentConfig(hash_threads=1)}], indirect=True)
@pytest.mark.limits
async def test_checks_wait_for_a_hashing_thread(torrent, torrent_model, test_data):
    """
    Checks take one of the hashing threads shared by every torrent,
    and pieces whose bits share a byte of the resume file are both saved
    """
    torrent.want([5, 6])
    async with torrent.shared.hashing:
        arrive(torrent, 5, torrent_model.layout.piece_range(5).read(test_data))
        arrive(torrent, 6, torrent_model.layout.piece_range(6).read(test_data))
        await anyio.wait_all_tasks_blocked()
        assert torrent.picker.piece_state(5) is PieceState.CHECKING
        assert torrent.picker.piece_state(6) is PieceState.CHECKING
    await torrent.fetch([5, 6])
    assert list(torrent.store.load_have()) == [5, 6]


@pytest.mark.parametrize("config", [{"torrents": TorrentConfig(max_open_files=1)}], indirect=True)
@pytest.mark.limits
async def test_writes_wait_for_a_file(torrent, torrent_model, test_data):
    """
    Reading and writing torrents' files takes one of the open files shared by every torrent,
    so a piece that passes is written once there's one free
    """
    torrent.want([5])
    async with torrent.shared.files:
        arrive(torrent, 5, torrent_model.layout.piece_range(5).read(test_data))
        # the check hashes it in a worker thread first, so wait for the write to queue
        with anyio.fail_after(1):
            while not torrent.shared.files.statistics().tasks_waiting:
                await anyio.sleep(0.01)
        assert torrent.picker.piece_state(5) is PieceState.CHECKING
    await torrent.fetch([5])
    assert list(torrent.store.load_have()) == [5]


async def test_data_on_disk_is_checked(new_torrent, test_data):
    """
    Without a resume file, the data already on disk is checked, like files from another
    client, so the good pieces aren't fetched, and they start the resume file
    """
    shutil.copytree(test_data, new_torrent.store.root, dirs_exist_ok=True)
    piece = new_torrent.layout.piece_range(5)
    first = piece if isinstance(piece, V2PieceRange) else piece.ranges[0]
    with new_torrent.store.path(first.full_path).open("r+b") as f:
        f.seek(first.range_start)
        f.write(b"x")
    await new_torrent._check_disk()
    assert new_torrent.have.count() == new_torrent.n_pieces - 1
    assert new_torrent.picker.n_wanted == 0
    new_torrent.want()
    assert new_torrent.picker.n_wanted == 1
    assert 5 not in new_torrent.have
    assert new_torrent.downloaded == 0
    assert new_torrent.store.load_have() == new_torrent.have


async def test_resume_file_is_trusted(new_torrent, torrent_model, test_data):
    """
    A torrent made where there's a resume file has what it says,
    and what's on disk isn't checked
    """
    await new_torrent.store.create_resume(Bitfield.from_pieces(new_torrent.n_pieces, [5]))
    shutil.copytree(test_data, new_torrent.store.root, dirs_exist_ok=True)
    t = TorrentHandle(torrent_model, new_torrent.store.root, new_torrent.shared, trackers=[])
    checking = Mock()
    t.add_callback(TorrentState.CHECKING, checking)
    async with anyio.create_task_group() as tg:
        tg.start_soon(t.run)
        await t.wait_state(TorrentState.RUNNING)
        await t.stop()
    assert list(t.have) == [5]
    checking.assert_not_called()


@pytest.mark.confinement
async def test_resume_file_is_out_of_reach(new_torrent, state_dir):
    """The resume file is in the state directory, where no file in a torrent can reach it"""
    path = new_torrent.store.resume_path
    assert path.is_relative_to(state_dir)
    assert not path.is_relative_to(new_torrent.store.root)
    with pytest.raises(ValueError):
        new_torrent.store.path(os.path.relpath(path, new_torrent.store.root))


async def test_resume_file_for_each_root(new_torrent, torrent_model, test_data, tmp_path):
    """
    The same torrent fetched into another directory has its own resume file,
    so it doesn't get the first one's pieces, even when the data is there too
    """
    shutil.copytree(test_data, new_torrent.store.root, dirs_exist_ok=True)
    await new_torrent._check_disk()
    assert new_torrent.have.count() == new_torrent.n_pieces
    other_root = tmp_path / "other"
    shutil.copytree(test_data, other_root)
    other = TorrentHandle(torrent_model, other_root, new_torrent.shared, trackers=[])
    assert other.store.resume_path != new_torrent.store.resume_path
    assert other.have.count() == 0
    assert new_torrent.store.load_have().count() == new_torrent.n_pieces


@pytest.mark.parametrize("torrent_model", ["padded_torrent"], indirect=True)
async def test_padding_isnt_fetched(torrent, padded_data):
    """
    Padfiles at the end of a piece aren't asked for, and the piece still passes its check,
    without the padding being written. A piece that's all padding is had with nothing fetched.
    """
    torrent.want([0, 1])
    has = Bitfield.full(torrent.n_pieces)
    blocks = [Block(0, 0, B), Block(0, B, 100)]
    assert [torrent.picker.pick(has, PEER) for _ in range(3)] == [*blocks, None]
    for block in blocks:
        data = padded_data[block.begin : block.begin + block.length]
        torrent._block_arrived(block, data, PEER)
    await torrent.fetch([0, 1])
    assert torrent.downloaded == B + 100
    assert torrent.store.path("t/a").read_bytes() == padded_data[: B + 100]
    assert not torrent.store.path("t/.pad").exists()


@pytest.mark.bans
async def test_bad_piece_from_one_peer(new_torrent):
    """The peer is banned for every torrent, and the piece is open to fetch again"""
    new_torrent.want([5])
    arrive(new_torrent, 5, bytes(2 * B))
    await new_torrent._check(ReceivedPiece(5, new_torrent._blocks.pop(5)))
    assert new_torrent.hash_failures == 1
    assert new_torrent.shared.is_banned(PEER)
    assert new_torrent.picker.piece_state(5) is PieceState.OPEN


@pytest.mark.bans
async def test_bad_block_found_when_the_piece_passes(new_torrent, torrent_model, test_data):
    """
    When a piece from two peers fails, nobody is banned yet. Once it passes,
    the peer whose block was different is.
    """
    good = torrent_model.layout.piece_range(5).read(test_data)
    # running would make it, and passing pieces are saved in it
    await new_torrent.store.create_resume(new_torrent.have)
    new_torrent.want([5])
    arrive(new_torrent, 5, bytes(B) + good[B:], senders=[PEER, OTHER])
    await new_torrent._check(ReceivedPiece(5, new_torrent._blocks.pop(5)))
    assert new_torrent.hash_failures == 1
    assert not new_torrent.shared.is_banned(PEER) and not new_torrent.shared.is_banned(OTHER)
    arrive(new_torrent, 5, good, senders=[OTHER])
    await new_torrent._check(ReceivedPiece(5, new_torrent._blocks.pop(5)))
    assert 5 in new_torrent.have
    assert new_torrent.shared.is_banned(PEER)
    assert not new_torrent.shared.is_banned(OTHER)


async def test_parole_ends_with_a_piece_that_passes(new_torrent, torrent_model, test_data):
    """
    Peers that sent a failed piece together go on parole, and one comes off it,
    in both pickers, once the piece it fetches alone passes
    """
    good = torrent_model.layout.piece_range(5).read(test_data)
    # running would make it, and passing pieces are saved in it
    await new_torrent.store.create_resume(new_torrent.have)
    new_torrent.peer_picker.found([PEER, OTHER], new_torrent.info_hashes[0], PeerSource.TRACKER)
    new_torrent.want([5])
    arrive(new_torrent, 5, good[:B] + bytes(B), senders=[PEER, OTHER])
    await new_torrent._check(ReceivedPiece(5, new_torrent._blocks.pop(5)))
    assert new_torrent.picker._parole_pieces == {PEER: None, OTHER: None}
    arrive(new_torrent, 5, good)
    assert new_torrent.picker._parole_pieces == {PEER: 5, OTHER: None}
    await new_torrent._check(ReceivedPiece(5, new_torrent._blocks.pop(5)))
    assert 5 in new_torrent.have
    assert PEER not in new_torrent.picker._parole_pieces
    assert not new_torrent.peer_picker._records[PEER].on_parole
    # and the block the other sent before is found to be the bad one
    assert new_torrent.shared.is_banned(OTHER)
