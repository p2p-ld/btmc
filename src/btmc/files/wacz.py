"""
WACZ files inside torrents.

A WACZ is a zip of web archive data, with lists of the archived pages
and an index of every archived URL. See https://specs.webrecorder.net/wacz/latest/
"""

import json
from collections.abc import AsyncIterator
from enum import IntEnum
from typing import NotRequired, TypedDict

import anyio
import anyio.to_thread

from btmc.files.zip import TorrentZip
from btmc.logging import BtmcLogger, init_logger

PAGES = "pages/pages.jsonl"
EXTRA_PAGES = "pages/extraPages.jsonl"
MAX_PAGE_RECORD = 64 * 1024 * 1024
"""
The longest line of a page file we read, far longer than any page record should be,
so a crafted page file can't make us hold all of it in memory as one line
"""


class LoadState(IntEnum):
    """How far Browsertrix got loading a page"""

    FAILED = 0
    CONTENT_LOADED = 1
    FULL_PAGE_LOADED = 2
    EXTRACTION_DONE = 3
    BEHAVIORS_DONE = 4


class Page(TypedDict):
    """
    One archived page.

    The WACZ spec only requires ``url`` and ``ts``. These are the fields Browsertrix writes,
    and we assume crawls come from Browsertrix.
    """

    id: str
    url: str
    ts: str
    """When the page was captured, as an RFC 3339 datetime"""
    loadState: LoadState
    title: NotRequired[str]
    mime: NotRequired[str]
    status: NotRequired[int]
    """
    The HTTP status, or Browsertrix's own codes for failures with no response:
    999 couldn't connect, 899 couldn't resolve the host.
    Missing if there's no status at all.
    """
    seed: NotRequired[bool]
    """Only there, and true, for seed pages"""
    depth: NotRequired[int]
    favIconUrl: NotRequired[str]
    text: NotRequired[str]
    """Text extracted from the page, if the crawl was asked to save it"""


class TorrentWACZ(TorrentZip):
    """A WACZ file inside a torrent"""

    async def pages(self, extra: bool = False, batch_size: int = 1000) -> AsyncIterator[list[Page]]:
        """
        The archived pages from ``pages/pages.jsonl``, ``batch_size`` at a time.
        If ``extra`` is true, then the ones from ``pages/extraPages.jsonl`` after them.

        Skips page files the WACZ doesn't have, and logs and skips records that aren't
        pages we can read. Raises BadZipFile for a record longer than
        :data:`.MAX_PAGE_RECORD`.
        """
        log = init_logger("files.wacz", self.client.config, self.path)
        names = await self.namelist()
        for name in (PAGES, EXTRA_PAGES) if extra else (PAGES,):
            if name not in names:
                continue
            first = True
            async for lines in self.lines(name, batch_size, MAX_PAGE_RECORD):
                pages = await anyio.to_thread.run_sync(_parse_pages, lines, first, log)
                first = False
                if pages:
                    yield pages


def _parse_pages(lines: list[bytes], first: bool, log: BtmcLogger) -> list[Page]:
    pages: list[Page] = []
    for line in lines:
        if not line.strip():
            continue
        try:
            record = json.loads(line)
            # the first line of a page file is a header like {"format": "json-pages-1.0", ...}
            if first and "format" in record:
                continue
            record["loadState"] = LoadState(record["loadState"])
        except (ValueError, KeyError, TypeError) as e:
            log.warning("skipping a page record we can't read: %r", e)
            continue
        finally:
            first = False
        pages.append(record)
    return pages
