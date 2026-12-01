"""Fresh signed links for files whose link expired or that the CDN refused.

OnlyFans signs each file's link for a limited time and for the IP that fetched
it. Instead of leaving such a file for the next scrape, the post or message it
belongs to is fetched again through the same account, so through the same proxy
tunnel and IP, and the file takes the new link. DRM videos are signed through
their manifest instead and are left as they are.
"""

from __future__ import annotations

import asyncio
import logging
from collections import defaultdict
from collections.abc import Iterable
from typing import Any

from ultima_scraper_api.helpers.url_diagnostics import diagnose_url

from ...download_manager import DownloadItem

logger = logging.getLogger(__name__)

# Contents re-fetched per batch at most, and at once: a burst of expired links
# should not turn into a burst of API calls.
MAX_CONTENTS_PER_BATCH = 50
CONCURRENCY = 4
POST_CONTENT_TYPES = frozenset({"posts", "archivedposts", "archived", "streams"})
MESSAGE_CONTENT_TYPES = frozenset({"messages"})


def link_expired(item: DownloadItem) -> bool:
    if not item.url:
        return False
    policy = diagnose_url(item.url).policy
    return bool(policy and policy.is_expired)


def refreshable(item: DownloadItem) -> bool:
    is_drm = item.media_metadata is not None and item.media_metadata.drm
    return item.content_id is not None and item.media_id is not None and not is_drm


def _content_kind(content_type: Any) -> str | None:
    name = str(getattr(content_type, "value", content_type) or "").replace("_", "").replace(" ", "").lower()
    if name in POST_CONTENT_TYPES:
        return "post"
    if name in MESSAGE_CONTENT_TYPES:
        return "message"
    return None


def _fresh_urls(content: Any) -> dict[int, str]:
    urls: dict[int, str] = {}
    for media in getattr(content, "media", None) or []:
        files = getattr(media, "files", None)
        full = getattr(files, "full", None) if files is not None else None
        url = getattr(full, "url", None)
        if url and getattr(media, "canView", False) and getattr(files, "drm", None) is None:
            urls[int(media.id)] = url
    return urls


async def refresh_links(
    authed: Any,
    *,
    performer_id: int,
    content_type: Any,
    items: Iterable[DownloadItem],
) -> int:
    """Give each item a freshly signed link where its content has one; returns how many."""
    kind = _content_kind(content_type)
    account = getattr(authed, "user", None)
    if kind is None or account is None:
        return 0
    by_content: dict[int, list[DownloadItem]] = defaultdict(list)
    for item in items:
        if refreshable(item):
            by_content[int(item.content_id)].append(item)  # type: ignore[arg-type]
    if len(by_content) > MAX_CONTENTS_PER_BATCH:
        logger.info(
            "Refreshing links for %s of %s contents in this batch", MAX_CONTENTS_PER_BATCH, len(by_content)
        )
    gate = asyncio.Semaphore(CONCURRENCY)

    async def refresh(content_id: int, group: list[DownloadItem]) -> int:
        async with gate:
            try:
                if kind == "post":
                    content = await account.get_post(content_id)
                else:
                    content = await account.get_message_by_id(user_id=performer_id, message_id=content_id)
            except Exception as exc:
                logger.warning("Could not re-fetch %s %s for fresh links: %s", kind, content_id, exc, exc_info=True)
                return 0
        urls = _fresh_urls(content)
        refreshed = 0
        for item in group:
            url = urls.get(int(item.media_id))  # type: ignore[arg-type]
            if url and url != item.url:
                item.url = url
                item.http_status = None
                refreshed += 1
        return refreshed

    contents = list(by_content.items())[:MAX_CONTENTS_PER_BATCH]
    counts = await asyncio.gather(*(refresh(content_id, group) for content_id, group in contents))
    total = sum(counts)
    if total:
        logger.info("Fresh links for %s files from %s %ss", total, len(contents), kind)
    return total
