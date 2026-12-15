import os
from collections import deque
from collections.abc import Iterable
from pathlib import Path

import anyio
from torrent_models import safe_join
from torrent_models.types.v1 import V1PieceRange
from torrent_models.types.v2 import BLOCK_SIZE, V2PieceRange

from btmc.protocol.messages import Bitfield


class PieceStore:
    """
    Writes verified pieces into the torrent's files, and saves which pieces we have.

    Files are created sparse, on first write. Which pieces we have is kept in a small
    resume file, so they aren't fetched again. It's kept outside of ``root``,
    so nothing in a torrent can reach it.
    The resume file is trusted as-is, without rechecking the data. Without one,
    whatever data is already there is checked with :meth:`.read_piece`, to make one.

    Reading and writing run in worker threads. Each call has at most one file open at a time,
    and holds one of ``files`` while it runs, so no more than that many are open at once.
    Pieces can be written at the same time, since they never overlap.

    Args:
        root: where the torrent's files go
        n_pieces: pieces in the torrent
        resume_path: the resume file for the torrent's data in ``root``
        files: files open at once, shared with other stores, see :attr:`.Shared.files`
    """

    def __init__(self, root: Path, n_pieces: int, resume_path: Path, files: anyio.CapacityLimiter):
        self.root = root.resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        self.n_pieces = n_pieces
        self.resume_path = resume_path
        self.resume_path.parent.mkdir(parents=True, exist_ok=True)
        self._files = files
        self._have_lock = anyio.Lock()
        """Held while saving that we have a piece, see :meth:`.save_have`"""
        self._paths: dict[str, Path] = {}

    def load_have(self) -> Bitfield | None:
        """The pieces we had last time, from the resume file, or None if there isn't a good one"""
        try:
            return Bitfield(self.n_pieces, self.resume_path.read_bytes())
        except (FileNotFoundError, ValueError):
            return None

    async def create_resume(self, have: Bitfield) -> None:
        """Write a new resume file, saying we have these pieces"""
        async with self._files:
            await anyio.to_thread.run_sync(self._create_resume, have)

    def _create_resume(self, have: Bitfield) -> None:
        tmp = self.resume_path.with_name(self.resume_path.name + ".tmp")
        tmp.write_bytes(have.bits)
        os.replace(tmp, self.resume_path)

    async def save_have(self, index: int) -> None:
        """Save that we have a piece to the resume file, made by :meth:`.create_resume`"""
        # each save reads and rewrites the byte holding the piece's bit,
        # so saves of pieces sharing a byte can't overlap
        async with self._have_lock, self._files:
            await anyio.to_thread.run_sync(self._save_have, index)

    def _save_have(self, index: int) -> None:
        fd = os.open(self.resume_path, os.O_RDWR)
        try:
            (byte,) = os.pread(fd, 1, index >> 3)
            os.pwrite(fd, bytes([byte | 0x80 >> (index & 7)]), index >> 3)
        finally:
            os.close(fd)

    def path(self, full_path: str) -> Path:
        """Where a file in the torrent is on disk"""
        if full_path not in self._paths:
            self._paths[full_path] = safe_join(self.root, full_path)
        return self._paths[full_path]

    def any_exist(self, full_paths: Iterable[str]) -> bool:
        """Whether any of these files in the torrent are on disk"""
        return any(self.path(full_path).exists() for full_path in full_paths)

    async def read_piece(self, piece: V1PieceRange | V2PieceRange) -> list[bytes] | None:
        """
        A piece's data, from the files it covers, with zeros for padfiles,
        or None if any of it isn't on disk.
        v2 pieces come in 16 KiB blocks, since that's how they're checked.
        """
        async with self._files:
            return await anyio.to_thread.run_sync(self._read_piece, piece)

    def _read_piece(self, piece: V1PieceRange | V2PieceRange) -> list[bytes] | None:
        try:
            if isinstance(piece, V2PieceRange):
                data = self._read_file(piece.full_path, piece.range_start, piece.range_end)
                return [data[i : i + BLOCK_SIZE] for i in range(0, len(data), BLOCK_SIZE)]
            return [
                (
                    bytes(f.range_end - f.range_start)
                    if f.is_padfile
                    else self._read_file(f.full_path, f.range_start, f.range_end)
                )
                for f in piece.ranges
            ]
        except (FileNotFoundError, EOFError):
            return None

    async def write(self, piece: V1PieceRange | V2PieceRange, blocks: list[bytes]) -> None:
        """Write a verified piece into the files it covers"""
        async with self._files:
            await anyio.to_thread.run_sync(self._write_piece, piece, blocks)

    def _write_piece(self, piece: V1PieceRange | V2PieceRange, blocks: list[bytes]) -> None:
        # written from the blocks themselves, since joining them would copy the whole piece
        if isinstance(piece, V2PieceRange):
            self._write_file(piece.full_path, piece.range_start, [memoryview(b) for b in blocks])
            return
        # blocks and pieces can span across multiple files,
        # so we collect each file's parts, storing the excess in a deque,
        # and write them all in one go.
        rest = deque(memoryview(b) for b in blocks)
        for f in piece.ranges:
            n = f.range_end - f.range_start
            parts = []
            while n and rest:
                part = rest.popleft()
                if len(part) > n:
                    rest.appendleft(part[n:])
                    part = part[:n]
                parts.append(part)
                n -= len(part)
            # an empty file in the piece has no parts, and is created all the same
            if not f.is_padfile:
                self._write_file(f.full_path, f.range_start, parts)

    def _write_file(self, full_path: str, offset: int, parts: list[memoryview]) -> None:
        """Write the parts one after another into a file, from ``offset``"""
        path = self.path(full_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o644)
        try:
            for data in parts:
                while data:
                    n = os.pwrite(fd, data, offset)
                    data, offset = data[n:], offset + n
        finally:
            os.close(fd)

    async def read(self, full_path: str, start: int, end: int) -> bytes:
        async with self._files:
            return await anyio.to_thread.run_sync(self._read_file, full_path, start, end)

    def _read_file(self, full_path: str, start: int, end: int) -> bytes:
        fd = os.open(self.path(full_path), os.O_RDONLY)
        try:
            chunks = []
            while start < end:
                chunk = os.pread(fd, end - start, start)
                if not chunk:
                    raise EOFError(f"{full_path} ends before byte {end}")
                chunks.append(chunk)
                start += len(chunk)
            return b"".join(chunks)
        finally:
            os.close(fd)
