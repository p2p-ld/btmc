import shutil
from pathlib import Path

import anyio
import pytest

from btmc.config import TorrentConfig
from btmc.protocol.messages import Bitfield
from btmc.storage import PieceStore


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


@pytest.mark.parametrize("config", [{"torrents": TorrentConfig(max_open_files=1)}], indirect=True)
@pytest.mark.limits
async def test_files_wait_for_the_limiter(store, shared, torrent_model, test_data):
    """Writing and reading wait until one of the open files the store shares is free"""
    piece = torrent_model.layout.piece_range(5)
    data = piece.read(test_data)
    async with anyio.create_task_group() as tg, shared.files:
        tg.start_soon(store.write, piece, [data])
        await anyio.wait_all_tasks_blocked()
        assert shared.files.statistics().tasks_waiting == 1
    blocks = await store.read_piece(piece)
    assert blocks is not None
    assert b"".join(blocks) == data
