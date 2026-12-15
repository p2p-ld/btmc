import io
import struct
import zipfile
from types import SimpleNamespace

import anyio
import pytest

from btmc import TorrentZip
from btmc.files import zip as zip_module

from ..fixtures import ZIP_MEMBERS

CRAFTED_MEMBERS = {"a.txt": b"a" * 1000, "b.txt": b"b" * 1000, "ünï.txt": b"u" * 10}
"""Members of the zips that are edited byte by byte to test the checks on reading them"""


@pytest.mark.libtorrent
async def test_zip_members(client, seeded, test_data):
    """We can list and read the members of a zip in a torrent"""
    tzip = TorrentZip(client, seeded, "archive.zip")
    assert sorted(await tzip.namelist()) == sorted(ZIP_MEMBERS)
    with zipfile.ZipFile(test_data / "testdata" / "archive.zip") as source:
        for name in ZIP_MEMBERS:
            assert await tzip.read(name) == source.read(name), name


@pytest.mark.libtorrent
async def test_zip_lines(client, seeded, test_data):
    """We can read the lines of a member of a zip in a torrent in batches"""
    tzip = TorrentZip(client, seeded, "archive.zip")
    batches = [batch async for batch in tzip.lines("deflated.txt", 7)]
    with zipfile.ZipFile(test_data / "testdata" / "archive.zip") as source:
        expected = source.read("deflated.txt").splitlines(keepends=True)
    assert all(len(batch) == 7 for batch in batches[:-1])
    assert [line for batch in batches for line in batch] == expected


async def test_zip_cancel_while_fetching(client, one_torrent):
    """Cancelling a read that's waiting in a worker thread for pieces that never come stops it"""
    tzip = TorrentZip(client, one_torrent, "archive.zip")
    with anyio.move_on_after(0.2) as scope:
        await tzip.namelist()
    assert scope.cancelled_caught
    assert one_torrent.have.count() == 0


@pytest.mark.libtorrent
async def test_zip_fetches_only_what_it_needs(client, seeded):
    """Reading a small member only fetches the zip's index and the member's pieces"""
    tzip = TorrentZip(client, seeded, "archive.zip")
    await tzip.read("dir/small.txt")
    length = seeded.layout.file("archive.zip").length
    zip_pieces = seeded.layout.byte_range_pieces("archive.zip", 0, length)
    # 64 KiB of zip tail is 3-4 pieces, and the member is 1-2
    assert seeded.have.count() <= 6
    # the stored member alone is 40 pieces
    assert len(zip_pieces) > 40


class _HeldClient:
    """Reads a zip from memory, holding back reads that touch one byte range until let go"""

    def __init__(self, data: bytes, held: tuple[int, int]):
        self.data = data
        self.held = held
        self.holding = anyio.Event()
        self.let_go = anyio.Event()

    async def read(self, t, path: str, start: int, end: int) -> bytes:
        if start < self.held[1] and end > self.held[0]:
            self.holding.set()
            await self.let_go.wait()
        return self.data[start:end]


async def test_zip_members_read_independently(torrent_model, test_data):
    """Reading one member doesn't wait while another member's read waits for its pieces"""
    path = test_data / "testdata" / "archive.zip"
    with zipfile.ZipFile(path) as source:
        stored = source.getinfo("stored.bin")
        expected = source.read("dir/small.txt")
    held = (stored.header_offset + 100, stored.header_offset + 200)
    client = _HeldClient(path.read_bytes(), held)
    t = SimpleNamespace(layout=torrent_model.layout)
    tzip = TorrentZip(client, t, "archive.zip")  # type: ignore[arg-type]

    waiting = await tzip.open_member("stored.bin")
    other = await tzip.open_member("dir/small.txt")
    try:
        async with anyio.create_task_group() as tg:
            tg.start_soon(waiting.read, 0, 1000)
            await client.holding.wait()
            assert await other.read(0, 1000) == expected
            client.let_go.set()
    finally:
        waiting.close()
        other.close()


async def read_member(data: bytes, name: str) -> bytes:
    """A member of a zip in memory, read the way a mounted torrent reads it"""
    # holding back nothing
    client = _HeldClient(data, (0, 0))
    t = SimpleNamespace(layout=SimpleNamespace(file=lambda path: SimpleNamespace(length=len(data))))
    tzip = TorrentZip(client, t, "test.zip")  # type: ignore[arg-type]
    member = await tzip.open_member(name)
    try:
        return await member.read(0, 1 << 20)
    finally:
        member.close()


def make_zip(compression: int = zipfile.ZIP_STORED) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression) as zf:
        for name, content in CRAFTED_MEMBERS.items():
            zf.writestr(name, content)
    return buf.getvalue()


def central_entry(data: bytes | bytearray, name: str) -> int:
    """Where a member's entry in the central directory starts. Its name comes 46 bytes in."""
    return data.index(name.encode(), data.index(b"PK\x01\x02")) - 46


@pytest.mark.parametrize("compression", [zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED])
@pytest.mark.validation
async def test_crafted_members_read(compression):
    data = make_zip(compression)
    for name, content in CRAFTED_MEMBERS.items():
        assert await read_member(data, name) == content


@pytest.mark.validation
async def test_header_with_another_name():
    """A local header has to have the name the central directory gives the member"""
    data = bytearray(make_zip())
    offset = data.index(b"b.txt")
    data[offset : offset + 5] = b"c.txt"
    with pytest.raises(zipfile.BadZipFile, match="another name"):
        await read_member(bytes(data), "b.txt")


@pytest.mark.validation
async def test_overlapping_members():
    """A member whose data runs into the next one's is refused, as in overlapping zip bombs"""
    data = bytearray(make_zip())
    entry = central_entry(data, "a.txt")
    size = struct.unpack_from("<L", data, entry + 20)[0]
    struct.pack_into("<L", data, entry + 20, size + 1)
    with pytest.raises(zipfile.BadZipFile, match="overlaps"):
        await read_member(bytes(data), "a.txt")
    assert await read_member(bytes(data), "b.txt") == CRAFTED_MEMBERS["b.txt"]


@pytest.mark.validation
async def test_compression_without_a_limit():
    """Members compressed with methods that expand much further than deflate are refused"""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_BZIP2) as zf:
        zf.writestr("a.txt", b"a" * 1000)
    with pytest.raises(NotImplementedError, match="compression method"):
        await read_member(buf.getvalue(), "a.txt")


@pytest.mark.validation
def test_long_lines():
    """
    Given a longest line, a longer one is refused rather than held in memory,
    and without one, lines can be any length
    """
    content = b"short\n" + b"x" * 11
    member = io.BytesIO(content)
    assert zip_module._read_lines(member, 1, 10) == [b"short\n"]
    with pytest.raises(zipfile.BadZipFile, match="longer than 10 bytes"):
        zip_module._read_lines(member, 1, 10)
    assert zip_module._read_lines(io.BytesIO(content), 2, None) == [b"short\n", b"x" * 11]


@pytest.mark.parametrize("flag", [1 << 0, 1 << 5, 1 << 6])
@pytest.mark.validation
async def test_unsupported_members(flag):
    """Members that are encrypted, or use features zipfile can't read, are refused"""
    data = bytearray(make_zip())
    entry = central_entry(data, "a.txt")
    flags = struct.unpack_from("<H", data, entry + 8)[0]
    struct.pack_into("<H", data, entry + 8, flags | flag)
    with pytest.raises(NotImplementedError):
        await read_member(bytes(data), "a.txt")
