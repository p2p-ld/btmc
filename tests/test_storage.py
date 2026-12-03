import shutil
from pathlib import Path

import anyio
import pytest
from torrent_models import Torrent

from btmc.protocol.messages import Bitfield
from btmc.storage import PieceStore


@pytest.fixture
def store(tmp_path: Path, torrent: Torrent) -> PieceStore:
    n_pieces = torrent.layout.n_pieces
    files = anyio.CapacityLimiter(1)
    return PieceStore(tmp_path / "data", n_pieces, tmp_path / "state" / "t.have", files)


@pytest.mark.validation
async def test_resume_file(store: PieceStore, test_data: Path):
    """There's no resume file until one is made, and a wrong-sized one doesn't count"""
    shutil.copytree(test_data, store.root, dirs_exist_ok=True)
    assert store.load_have() is None
    have = Bitfield(store.n_pieces)
    have.add(3)
    await store.create_resume(have)
    await store.save_have(9)
    have.add(9)
    assert store.load_have() == have
    store.resume_path.write_bytes(b"\xff")
    assert store.load_have() is None


@pytest.mark.limits
async def test_files_wait_for_the_limiter(store: PieceStore, torrent: Torrent, test_data: Path):
    """Writing and reading wait until one of the open files the store shares is free"""
    piece = torrent.layout.piece_range(5)
    data = piece.read(test_data)
    async with anyio.create_task_group() as tg, store._files:
        tg.start_soon(store.write, piece, [data])
        await anyio.wait_all_tasks_blocked()
        assert store._files.statistics().tasks_waiting == 1
    blocks = await store.read_piece(piece)
    assert blocks is not None
    assert b"".join(blocks) == data
