from unittest.mock import Mock

import anyio
import pytest
from torrent_models import KiB, Torrent
from torrent_models.hashing.hybrid import add_padfiles
from torrent_models.types import FileItem

from btmc.config import Config
from btmc.exceptions import PieceMissing
from btmc.protocol.events import Event
from btmc.protocol.messages import Bitfield
from btmc.protocol.peer import Peer
from btmc.protocol.piece_picker import PiecePicker, PieceState
from btmc.protocol.shared import ByteLimit
from btmc.types import Addr, Block

PEER = Addr.parse("10.0.0.1", 1)
ON_PAROLE = Addr.parse("10.0.0.2", 1)
PIECE_LENGTH = 64 * KiB
PIECE = 40000
"""The data in each piece before its padding: three blocks, two of 16384 bytes and one of 7232"""
MEMORY = 1024**3
"""Plenty of room in memory for pieces"""


def padded_torrent_model(files: list[FileItem]) -> Torrent:
    """A torrent of the files, each padded out to the end of its last piece"""
    files = add_padfiles(files, PIECE_LENGTH)
    n_pieces = sum(f.length for f in files) // PIECE_LENGTH
    info = {"name": "t", "piece length": PIECE_LENGTH, "pieces": bytes(20 * n_pieces)}
    return Torrent.model_validate({"info": {**info, "files": files}})


TEN_PIECES = padded_torrent_model([FileItem(path=[str(i)], length=PIECE) for i in range(10)])


@pytest.fixture
def picker() -> PiecePicker:
    """A picker for :data:`.TEN_PIECES`, with plenty of room in memory"""
    return PiecePicker(TEN_PIECES.layout, Config(), ByteLimit(MEMORY))


def test_padding_isnt_asked_for():
    """
    The padding at the end of a piece isn't asked for,
    and a piece that's all padding is had from the start, so it's never fetched or checked
    """
    a, b = FileItem(path=["a"], length=PIECE), FileItem(path=["b"], length=PIECE)
    layout = padded_torrent_model([a, FileItem.padfile(PIECE_LENGTH), b]).layout
    picker = PiecePicker(layout, Config(), ByteLimit(MEMORY))
    assert picker.piece_state(1) is PieceState.HAVE
    opened = []
    picker.add_callback(Event.PIECES_OPENED, opened.extend)
    picker.want([1, 2])
    assert opened == [2]
    picked = [picker.pick(Bitfield.from_pieces(3, [1, 2]), PEER) for _ in range(4)]
    assert picked == [
        Block(2, 0, 16384),
        Block(2, 16384, 16384),
        Block(2, 32768, 7232),
        None,
    ]


@pytest.mark.parametrize(
    ("files", "had"),
    [
        pytest.param(
            [
                FileItem(path=["a"], length=PIECE_LENGTH + 1),
                FileItem.padfile(3 * PIECE_LENGTH - 1),
                FileItem(path=["b"], length=PIECE_LENGTH),
            ],
            [2, 3],
            id="one padfile over several pieces",
        ),
        pytest.param(
            [
                FileItem(path=["a"], length=PIECE_LENGTH),
                FileItem.padfile(PIECE_LENGTH // 4),
                FileItem.padfile(3 * PIECE_LENGTH // 4),
                FileItem(path=["b"], length=PIECE_LENGTH),
            ],
            [1],
            id="padfiles side by side",
        ),
        pytest.param(
            [FileItem(path=["a"], length=PIECE_LENGTH), FileItem.padfile(PIECE_LENGTH // 2)],
            [1],
            id="the last, shorter, piece",
        ),
        pytest.param(
            [
                FileItem(path=["a"], length=PIECE_LENGTH // 2),
                FileItem.padfile(PIECE_LENGTH // 2),
                FileItem(path=["b"], length=PIECE_LENGTH),
            ],
            [],
            id="padding in part of a piece",
        ),
    ],
)
def test_pieces_of_padding_are_had(files, had):
    """Pieces made entirely of padfiles are had from the start, wherever the padfiles are"""
    n_pieces = -(-sum(f.length for f in files) // PIECE_LENGTH)
    info = {"name": "t", "piece length": PIECE_LENGTH, "pieces": bytes(20 * n_pieces)}
    layout = Torrent.model_validate({"info": {**info, "files": files}}).layout
    picker = PiecePicker(layout, Config(), ByteLimit(MEMORY))
    assert [index for index in range(n_pieces) if index in picker.have] == had


@pytest.mark.limits
def test_no_new_piece_without_room():
    """
    A piece holds room in memory from when it starts, so while the pieces being fetched
    or checked fill it, no new piece is started, though ones already started are finished,
    and one passing makes room for another
    """
    picker = PiecePicker(TEN_PIECES.layout, Config(), ByteLimit(2 * PIECE))
    picker.want([1, 2, 3])
    assert picker.pick(Bitfield.from_pieces(10, [2]), PEER) == Block(2, 0, 16384)
    for block in [picker.pick(Bitfield.from_pieces(10, [1]), PEER) for _ in range(3)]:
        assert picker.received(block)
    assert picker.piece_state(1) is PieceState.CHECKING
    assert picker.pick(Bitfield.from_pieces(10, [2]), PEER) == Block(2, 16384, 16384)
    assert picker.pick(Bitfield.from_pieces(10, [3]), PEER) is None
    picker.passed(1)
    assert picker.pick(Bitfield.from_pieces(10, [3]), PEER) == Block(3, 0, 16384)


@pytest.mark.limits
def test_room_is_freed():
    """
    A piece's room in memory is freed once it passes, fails, or is fetched again
    from the start, and closing frees the rest, after which asking for blocks is an error
    """
    buffered = ByteLimit(MEMORY)
    picker = PiecePicker(TEN_PIECES.layout, Config(), buffered)
    picker.want([1, 2, 3, 4])
    for index in (1, 2):
        only = Bitfield.from_pieces(10, [index])
        for block in [picker.pick(only, PEER) for _ in range(3)]:
            assert picker.received(block)
    picker.paroled([ON_PAROLE])
    assert picker.pick(Bitfield.from_pieces(10, [3]), ON_PAROLE) == Block(3, 0, 16384)
    assert picker.pick(Bitfield.from_pieces(10, [4]), PEER) == Block(4, 0, 16384)
    assert buffered.held == 4 * PIECE

    picker.passed(1)
    assert buffered.held == 3 * PIECE
    picker.failed(2)
    assert buffered.held == 2 * PIECE
    picker.disconnected(ON_PAROLE)
    assert buffered.held == PIECE
    picker.close()
    assert buffered.held == 0
    with pytest.raises(RuntimeError):
        picker.pick(Bitfield.full(10), PEER)


def test_pieces_in_the_order_first_wanted(picker):
    """
    Pieces are started in the order they're first wanted, and finished before starting another
    """
    wanted = []
    picker.add_callback(Event.PIECES_OPENED, wanted.append)
    picker.want([5, 6])
    picker.want([1, 5])
    picker.want([6])
    assert wanted == [[5, 6], [1]]
    picked = [picker.pick(Bitfield.from_pieces(10, [1, 5, 6]), PEER) for _ in range(7)]
    assert picked == [
        Block(5, 0, 16384),
        Block(5, 16384, 16384),
        Block(5, 32768, 7232),
        Block(6, 0, 16384),
        Block(6, 16384, 16384),
        Block(6, 32768, 7232),
        Block(1, 0, 16384),
    ]


def test_out_of_range(picker):
    with pytest.raises(IndexError):
        picker.want([5, 10])
    assert not picker.is_wanted(5)


def test_only_what_the_peer_has(picker):
    picker.want([5, 6])
    assert picker.peer_has_wanted_pieces(Bitfield.from_pieces(10, [6]))
    assert not picker.peer_has_wanted_pieces(Bitfield.from_pieces(10, [1]))
    assert picker.pick(Bitfield.from_pieces(10, [6]), PEER) == Block(6, 0, 16384)
    assert picker.pick(Bitfield.from_pieces(10, [1]), PEER) is None


async def test_wanted_bitfield(picker):
    """
    The wanted bitfield has the wanted pieces we don't have,
    whether they pass after being fetched or found on disk
    """
    picker.want([1, 2, 3])
    assert picker._wanted_bitfield == Bitfield.from_pieces(10, [1, 2, 3])
    picker.passed(1)
    has = Bitfield.full(10)
    while (block := picker.pick(has, PEER)) is not None and block.piece == 2:
        picker.received(block)
    picker.passed(2)
    assert picker._wanted_bitfield == Bitfield.from_pieces(10, [3])


def test_pieces_we_have_arent_wanted():
    have = Bitfield.from_pieces(10, [5])
    picker = PiecePicker(TEN_PIECES.layout, Config(), ByteLimit(MEMORY), have)
    wanted = []
    picker.add_callback(Event.PIECES_OPENED, wanted.append)
    picker.want([5])
    assert wanted == []
    assert picker.piece_state(5) is PieceState.HAVE
    assert picker.n_wanted == 0
    assert picker.pick(Bitfield.from_pieces(10, [5]), PEER) is None


def test_peers_on_parole_fetch_pieces_alone(picker):
    """
    A peer on parole is only asked for blocks of a piece nobody else has started,
    and finishes asking for that one before it starts another,
    and nobody else is asked for blocks of it
    """
    picker.want([5, 6, 7])
    has = Bitfield.full(10)
    picker.paroled([ON_PAROLE])
    assert picker.pick(has, PEER) == Block(5, 0, 16384)
    # it starts its own piece rather than joining 5
    assert picker.pick(has, ON_PAROLE) == Block(6, 0, 16384)
    # the other peer finishes 5, then starts 7 rather than joining 6
    assert [picker.pick(has, PEER) for _ in range(3)] == [
        Block(5, 16384, 16384),
        Block(5, 32768, 7232),
        Block(7, 0, 16384),
    ]
    # and the one on parole keeps to its piece, without starting another until it's asked for
    assert [picker.pick(has, ON_PAROLE) for _ in range(3)] == [
        Block(6, 16384, 16384),
        Block(6, 32768, 7232),
        None,
    ]


def test_requests_drain_when_paroled(picker):
    """
    Blocks asked of a peer before it went on parole still arrive, and others carry on
    with that piece, while from then on the peer fetches a piece of its own.
    We might get more bad blocks from this peer, but that hastens its ban.
    """
    has = Bitfield.full(10)
    picker.want([5, 6])
    before = picker.pick(has, ON_PAROLE)
    picker.paroled([ON_PAROLE])
    assert picker.pick(has, ON_PAROLE) == Block(6, 0, 16384)
    assert picker.received(before)
    assert picker.pick(has, PEER) == Block(5, 16384, 16384)


def test_parole_piece_waits_through_a_choke(picker):
    """The blocks of its own piece a peer on parole won't send, after choking us, wait for it"""
    has = Bitfield.full(10)
    picker.want([5, 6])
    picker.paroled([ON_PAROLE])
    block = picker.pick(has, ON_PAROLE)
    picker.release_blocks(Mock(spec=Peer, addr=ON_PAROLE, requests={block}))
    # rather than joining 5
    assert picker.pick(has, PEER) == Block(6, 0, 16384)
    assert [picker.pick(has, ON_PAROLE) for _ in range(3)] == [
        Block(5, 16384, 16384),
        Block(5, 32768, 7232),
        block,
    ]


def test_parole_piece_is_fetched_again_once_its_peer_leaves(picker):
    """
    When a peer on parole leaves partway through its own piece, the piece is fetched again
    from the start, by anyone, and the peer is still on parole when it's back.
    One it had all of waits for its check.
    """
    has = Bitfield.full(10)
    opened = []
    picker.add_callback(Event.PIECES_OPENED, opened.extend)
    picker.want([5, 6])
    picker.paroled([ON_PAROLE])
    assert picker.received(picker.pick(has, ON_PAROLE))
    picker.disconnected(ON_PAROLE)
    assert opened == [5, 6, 5]
    assert picker.pick(has, PEER) == Block(5, 0, 16384)

    # back, it starts a piece of its own rather than joining 5
    blocks = [picker.pick(has, ON_PAROLE) for _ in range(3)]
    assert blocks == [Block(6, 0, 16384), Block(6, 16384, 16384), Block(6, 32768, 7232)]
    for block in blocks:
        assert picker.received(block)
    assert picker.piece_state(6) is PieceState.CHECKING
    picker.disconnected(ON_PAROLE)
    assert picker.piece_state(6) is PieceState.CHECKING
    assert opened == [5, 6, 5]


@pytest.mark.parametrize("parole_ends_first", [True, False])
def test_parole_piece_passes(picker, parole_ends_first):
    """
    A peer on parole starts no other piece while its own waits for its check,
    and once the piece passes and its parole ends, whichever we hear of first,
    it fetches like anyone
    """
    has = Bitfield.full(10)
    picker.want([5, 6])
    picker.paroled([ON_PAROLE])
    for block in [picker.pick(has, ON_PAROLE) for _ in range(3)]:
        assert picker.received(block)
    assert picker.piece_state(5) is PieceState.CHECKING
    # rather than starting 6
    assert picker.pick(has, ON_PAROLE) is None
    if parole_ends_first:
        picker.parole_ended([ON_PAROLE])
        picker.passed(5)
    else:
        picker.passed(5)
        assert picker.pick(has, ON_PAROLE) is None
        picker.parole_ended([ON_PAROLE])
    assert picker.pick(has, ON_PAROLE) == Block(6, 0, 16384)
    assert picker.pick(has, PEER) == Block(6, 16384, 16384)


@pytest.mark.parametrize("parole_ends_first", [True, False])
def test_parole_piece_fails(picker, parole_ends_first):
    """
    A peer on parole whose piece fails gets nothing more, and the piece is open to anyone
    once its parole ends, as it does when the peer is banned, whichever we hear of first
    """
    has = Bitfield.full(10)
    only_5 = Bitfield.from_pieces(10, [5])
    picker.want([5, 6])
    picker.paroled([ON_PAROLE])
    for block in [picker.pick(has, ON_PAROLE) for _ in range(3)]:
        assert picker.received(block)
    # rather than starting 6
    assert picker.pick(has, ON_PAROLE) is None
    if parole_ends_first:
        picker.parole_ended([ON_PAROLE])
        picker.failed(5)
    else:
        picker.failed(5)
        # rather than starting 5 again
        assert picker.pick(has, ON_PAROLE) is None
        assert picker.pick(only_5, PEER) is None
        picker.parole_ended([ON_PAROLE])
    assert picker.pick(only_5, PEER) == Block(5, 0, 16384)


def test_unrequested_blocks_are_picked_again(picker):
    """Blocks asked of a peer that choked us or went away are asked of the next peer"""
    picker.want([5, 6])
    has = Bitfield.from_pieces(10, [5, 6])
    assert picker.pick(has, PEER) == Block(5, 0, 16384)
    picker.release_blocks(Mock(spec=Peer, addr=PEER, requests={Block(5, 0, 16384)}))
    picked = [picker.pick(has, PEER) for _ in range(4)]
    assert picked == [
        Block(5, 16384, 16384),
        Block(5, 32768, 7232),
        Block(5, 0, 16384),
        Block(6, 0, 16384),
    ]


def test_states(picker):
    has = Bitfield.from_pieces(10, [5])
    assert picker.piece_state(5) is PieceState.UNWANTED
    picker.want([5])
    assert picker.piece_state(5) is PieceState.OPEN
    picker.pick(has, PEER)
    picker.received(Block(5, 0, 16384))
    assert picker.piece_state(5) is PieceState.DOWNLOADING
    for block in [Block(5, 16384, 16384), Block(5, 32768, 7232)]:
        assert picker.pick(has, PEER) == block
        picker.received(block)
    assert picker.piece_state(5) is PieceState.CHECKING
    picker.passed(5)
    assert picker.piece_state(5) is PieceState.HAVE
    assert 5 in picker.have
    assert not picker.is_wanted(5)
    assert picker.n_wanted == 0


def test_callbacks_hear_each_state_entered(picker):
    """Including a failed piece opening again"""
    entered: list[tuple[Event, list[int]]] = []
    picker.add_callback(Event.PIECES_OPENED, lambda p: entered.append((Event.PIECES_OPENED, p)))
    picker.add_callback(Event.PIECES_STARTED, lambda p: entered.append((Event.PIECES_STARTED, p)))
    picker.add_callback(Event.PIECES_ARRIVED, lambda p: entered.append((Event.PIECES_ARRIVED, p)))
    picker.add_callback(Event.PIECES_HAD, lambda p: entered.append((Event.PIECES_HAD, p)))
    has = Bitfield.from_pieces(10, [5])
    picker.want([5])
    assert entered == [
        (Event.PIECES_OPENED, [5]),
    ]

    while (block := picker.pick(has, PEER)) is not None:
        picker.received(block)
    assert entered == [
        (Event.PIECES_OPENED, [5]),
        (Event.PIECES_STARTED, [5]),
        (Event.PIECES_ARRIVED, [5]),
    ]

    picker.failed(5)
    assert entered == [
        (Event.PIECES_OPENED, [5]),
        (Event.PIECES_STARTED, [5]),
        (Event.PIECES_ARRIVED, [5]),
        (Event.PIECES_OPENED, [5]),
    ]

    while (block := picker.pick(has, PEER)) is not None:
        picker.received(block)
    assert entered == [
        (Event.PIECES_OPENED, [5]),
        (Event.PIECES_STARTED, [5]),
        (Event.PIECES_ARRIVED, [5]),
        (Event.PIECES_OPENED, [5]),
        (Event.PIECES_STARTED, [5]),
        (Event.PIECES_ARRIVED, [5]),
    ]

    picker.passed(5)
    assert entered == [
        (Event.PIECES_OPENED, [5]),
        (Event.PIECES_STARTED, [5]),
        (Event.PIECES_ARRIVED, [5]),
        (Event.PIECES_OPENED, [5]),
        (Event.PIECES_STARTED, [5]),
        (Event.PIECES_ARRIVED, [5]),
        (Event.PIECES_HAD, [5]),
    ]


@pytest.mark.validation
def test_wrong_size_and_duplicate_blocks_arent_received(picker):
    picker.want([5])
    picker.pick(Bitfield.from_pieces(10, [5]), PEER)
    assert not picker.received(Block(5, 0, 5))
    assert picker.received(Block(5, 0, 16384))
    assert not picker.received(Block(5, 0, 16384))
    assert not picker.received(Block(6, 0, 16384))


def test_failed_piece_keeps_its_place(picker):
    """It's fetched again, after the pieces that were wanted before it"""
    picker.want([5, 6])
    while (block := picker.pick(Bitfield.from_pieces(10, [6]), PEER)) is not None:
        picker.received(block)
    picker.failed(6)
    assert picker.piece_state(6) is PieceState.OPEN
    assert picker.is_wanted(6)
    assert picker.pick(Bitfield.from_pieces(10, [5, 6]), PEER) == Block(5, 0, 16384)


def test_only_checking_pieces_fail(picker):
    picker.want([5])
    with pytest.raises(ValueError):
        picker.failed(5)
    picker.pick(Bitfield.from_pieces(10, [5]), PEER)
    with pytest.raises(ValueError):
        picker.failed(5)


def test_pieces_being_fetched_or_had_cant_pass(picker):
    """A piece passes once: not while some of its blocks are being fetched, or after it passed"""
    picker.want([5])
    picker.pick(Bitfield.from_pieces(10, [5]), PEER)
    with pytest.raises(ValueError):
        picker.passed(5)
    picker.passed(6)
    with pytest.raises(ValueError):
        picker.passed(6)


async def test_found_on_disk(picker):
    """
    Pieces whose data is on disk already pass without being fetched, wanted or not,
    and whoever's waiting for them is done
    """
    had = []
    picker.add_callback(Event.PIECES_HAD, had.extend)
    async with anyio.create_task_group() as tg:
        tg.start_soon(picker.wait, [5])
        await anyio.wait_all_tasks_blocked()
        picker.passed(5)
        picker.passed(8)
    assert list(picker.have) == [5, 8]
    assert had == [5, 8]
    assert picker.n_wanted == 0


async def test_passing_doesnt_strand_waiters_for_wanted(picker):
    """A piece passing when nothing is wanted doesn't lose whoever's waiting for a want"""
    async with anyio.create_task_group() as tg:
        tg.start_soon(picker.wait_for_wanted)
        await anyio.wait_all_tasks_blocked()
        picker.passed(5)
        picker.want([6])


async def test_wait(picker):
    """Waiters for overlapping pieces are each done once all of theirs are"""
    done = []

    async def wait(name: str, pieces: list[int]) -> None:
        await picker.wait(pieces)
        done.append(name)

    async with anyio.create_task_group() as tg:
        tg.start_soon(wait, "a", [5, 6])
        tg.start_soon(wait, "b", [6, 7])
        await anyio.wait_all_tasks_blocked()
        assert picker.n_wanted == 3
        for index in (6, 5):
            while (block := picker.pick(Bitfield.from_pieces(10, [index]), PEER)) is not None:
                picker.received(block)
            picker.passed(index)
            await anyio.wait_all_tasks_blocked()
        assert done == ["a"]
        while (block := picker.pick(Bitfield.from_pieces(10, [7]), PEER)) is not None:
            picker.received(block)
        picker.passed(7)
    assert done == ["a", "b"]


async def test_waiting_wants(picker):
    """Waiting for pieces wants them, and they stay wanted after the waiter is cancelled"""
    with anyio.move_on_after(0):
        await picker.wait([5, 6])
    assert picker.is_wanted(5) and picker.is_wanted(6)
    with pytest.raises(IndexError):
        await picker.wait([10])


async def test_wait_for_wanted(picker):
    """Waiting for anything to be wanted returns once something is, until we have all of it"""
    woke = []

    async def wait() -> None:
        await picker.wait_for_wanted()
        woke.append(True)

    async with anyio.create_task_group() as tg:
        tg.start_soon(wait)
        await anyio.wait_all_tasks_blocked()
        assert not woke
        picker.want([5])
    assert woke
    await picker.wait_for_wanted()

    while (block := picker.pick(Bitfield.from_pieces(10, [5]), PEER)) is not None:
        picker.received(block)
    picker.passed(5)
    async with anyio.create_task_group() as tg:
        tg.start_soon(wait)
        await anyio.wait_all_tasks_blocked()
        assert len(woke) == 1
        tg.cancel_scope.cancel()


async def test_close_ends_waits(picker):
    """Once the picker is closed, waiters now and later raise that their piece is missing"""
    missing = []

    async def wait() -> None:
        with pytest.raises(PieceMissing):
            await picker.wait([5])
        missing.append(5)

    async with anyio.create_task_group() as tg:
        tg.start_soon(wait)
        await anyio.wait_all_tasks_blocked()
        picker.close()
    assert missing == [5]
    with pytest.raises(PieceMissing):
        await picker.wait([5])
