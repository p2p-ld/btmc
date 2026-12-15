import json
from unittest.mock import Mock

import pytest

from btmc import TorrentWACZ
from btmc.files.wacz import LoadState, _parse_pages

from ..fixtures import EXTRA_PAGES, PAGES


@pytest.mark.libtorrent
async def test_wacz_pages(client, seeded):
    """We get the seed pages, and the extra pages after them if we ask, in batches"""
    wacz = TorrentWACZ(client, seeded, "crawl.wacz")
    assert [batch async for batch in wacz.pages()] == [PAGES]
    assert [batch async for batch in wacz.pages(extra=True)] == [PAGES, EXTRA_PAGES]
    # the header line takes up the first batch on its own, which isn't yielded empty
    assert [batch async for batch in wacz.pages(extra=True, batch_size=1)] == [
        [page] for page in PAGES + EXTRA_PAGES
    ]


@pytest.mark.validation
def test_bad_page_records_are_skipped():
    """Records that aren't pages we can read are logged and skipped, and the rest still come"""
    good = {"id": "1", "url": "https://example.com", "ts": "2024-01-01T00:00:00Z", "loadState": 4}
    lines = [
        json.dumps({"format": "json-pages-1.0"}).encode(),
        json.dumps(good).encode(),
        b"not json",
        json.dumps({"id": "2", "url": "https://example.com/2"}).encode(),
        json.dumps({**good, "loadState": 99}).encode(),
        b"[1, 2]",
        json.dumps({**good, "id": "3"}).encode(),
    ]
    log = Mock()
    pages = _parse_pages(lines, True, log)
    assert pages == [
        {**good, "loadState": LoadState.BEHAVIORS_DONE},
        {**good, "id": "3", "loadState": LoadState.BEHAVIORS_DONE},
    ]
    assert log.warning.call_count == 4
