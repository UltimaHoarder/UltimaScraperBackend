"""Saves the cover image of each scraped video, for ``save_video_covers``.

Covers are fetched while the scrape runs: their links are signed and expire, and
a scrape that downloads no media still fills in the covers of older videos.
They are not recorded as files of the media, since a recorded file means the
media itself is saved.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncGenerator, Sequence
from contextlib import AsyncExitStack, aclosing, asynccontextmanager
from dataclasses import dataclass, replace
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any
from urllib.parse import urlparse

from ultima_scraper_api import ContentType
from ultima_scraper_core.concurrency import map_unordered

from ...metadata_models import ContentMetadata, MediaMetadata
from .content import (
    _as_mapping,
    _content_type_name,
    _extract_preview_media_ids,
    _parse_created_at,
    picked_media_url,
)

if TYPE_CHECKING:
    from ....config import DownloadPathSetup, UltimaScraperCollectionConfig
    from ....offload.remote import RemoteStore
    from ...download_manager import DownloadItem, DownloadManager
    from ...drive_selection import UserDirectorySelection
    from ...models import Task, TaskRunContext
    from ..download.handler import DatabaseBackedUser

logger = logging.getLogger(__name__)

# Fills {media_type} in the folder format, so covers sit beside "Videos".
COVERS_MEDIA_TYPE = "covers"
COVER_SUFFIXES = frozenset({".jpg", ".jpeg", ".png", ".webp", ".gif", ".avif"})
# Sites don't give a cover's size; enough to pick a drive with room.
COVER_BYTES_ESTIMATE = 512 * 1024


@dataclass
class _Destination:
    """Where one performer's covers go."""

    user: DatabaseBackedUser
    selection: UserDirectorySelection
    remote: RemoteStore | None


def _cover_metadata(
    item: Any, content_type: ContentType | str, user_id: int, *, bought: bool
) -> list[MediaMetadata]:
    """The covers of the videos in ``item`` that the account can watch."""
    from ....manager import BackendManager

    media_list = getattr(item, "media", None) or getattr(item, "medias", None) or []
    covers: list[MediaMetadata] = []
    content: ContentMetadata | None = None
    for media in media_list:
        mapping = _as_mapping(media)
        can_view = mapping.get("canView") if mapping is not None else getattr(media, "canView", None)
        cover_url = None if can_view is False else picked_media_url(item, media, "preview_url_picker")
        if cover_url is None:
            continue
        if content is None:
            created_at = _parse_created_at(getattr(item, "created_at", None))
            price = BackendManager.normalize_price(item)
            paid = BackendManager.extract_paid_status(item, record_bought_content=bought)
            type_name = _content_type_name(content_type).lower()
            content = ContentMetadata(
                content_id=int(item.id),
                # Highlights are stored, and downloaded, as stories.
                api_type="stories" if type_name == "highlights" else type_name,
                user_id=user_id,
                created_at=created_at,  # type: ignore[arg-type]
                text=getattr(item, "text", None) or "",
                price=price,
                paid=price > 0 if paid is None else paid,
                preview_media_ids=_extract_preview_media_ids(item),
            )
        video = MediaMetadata.from_api_media(
            media_item=media,
            content_id=content.content_id,
            user_id=user_id,
            api_type=content.api_type,
            created_at=content.created_at,
            preview_media_ids=content.preview_media_ids,
        )
        if video.media_type != "videos":
            continue
        if content.created_at is None:
            content.created_at = video.created_at
        covers.append(
            replace(
                video,
                media_type=COVERS_MEDIA_TYPE,
                urls=[cover_url],
                drm=False,
                drm_key="",
                drm_media=None,
                content_metadata=content,
            )
        )
    return covers


def cover_filename(media_id: int, url: str) -> str:
    suffix = PurePosixPath(urlparse(url).path).suffix.lower()
    return f"{media_id}{suffix if suffix in COVER_SUFFIXES else '.jpg'}"


def _cover_items(
    covers: Sequence[MediaMetadata], destination: _Destination, setup: DownloadPathSetup
) -> list[DownloadItem]:
    """One item per cover file, pointed at a finished copy in another folder if there is one."""
    from ..download.results import use_kept_copies

    selection = destination.selection
    full = selection.requires_full_directory_render
    base = selection.root if full else selection.absolute_path
    items: dict[Path, DownloadItem] = {}
    for cover in covers:
        filename = cover_filename(cover.media_id, cover.urls[0])
        item = cover.to_download_item(
            filename=filename,
            api_user=destination.user,
            base_directory=base,
            directory_format_override=selection.directory_format,
            render_full_directory_format=full,
            download_setup=setup,
        )
        # The filename format describes the media's own file.
        item.filename = filename
        item.size = None
        items.setdefault(item.get_filepath(), item)
    use_kept_copies(list(items.values()), selection, base)
    return list(items.values())


class VideoCovers:
    """Saves covers for one scrape task; its connections open with the first cover."""

    def __init__(
        self,
        *,
        config: UltimaScraperCollectionConfig,
        context: TaskRunContext,
        task: Task,
        authed: Any,
        route_url: str | None,
        resources: AsyncExitStack[Any],
    ) -> None:
        self._config = config
        self._context = context
        self._task = task
        self._authed = authed
        self._route_url = route_url
        self._resources = resources
        self._bought = bool(getattr(task.payload, "paid_content_feed", False))
        self._manager: DownloadManager | None = None
        self._offload: Any = None
        # None: this performer has nowhere to save to, which was logged once.
        self._destinations: dict[int, _Destination | None] = {}

    async def save(self, items: Sequence[Any], content_type: ContentType | str, user: Any) -> None:
        """Save the covers that are missing. A cover never fails its scrape."""
        from ...download_manager import safe_failure_text

        user_id = 0
        try:
            user_id = int(user.id)
            covers: list[MediaMetadata] = []
            for item in items:
                try:
                    covers.extend(_cover_metadata(item, content_type, user_id, bought=self._bought))
                except (AttributeError, TypeError, ValueError) as exc:
                    logger.warning(
                        "No video covers for content %s: %s",
                        getattr(item, "id", "unknown"),
                        safe_failure_text(exc),
                    )
            if covers:
                await self._save(covers, user)
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "Could not save video covers for user %s: %s: %s",
                user_id,
                type(exc).__name__,
                safe_failure_text(exc),
            )

    async def _save(self, covers: list[MediaMetadata], user: Any) -> None:
        from ...download_manager import file_has_content

        manager = await self._open()
        destination = await self._destination(user, len(covers))
        if destination is None:
            return
        setup = self._config.settings.download_setup
        items = await asyncio.to_thread(_cover_items, covers, destination, setup)

        def split() -> tuple[list[DownloadItem], list[DownloadItem]]:
            here: list[DownloadItem] = []
            missing: list[DownloadItem] = []
            for item in items:
                (here if file_has_content(item.get_filepath()) else missing).append(item)
            return here, missing

        here, missing = await asyncio.to_thread(split)
        remote = destination.remote
        if remote is not None:
            missing = await self._not_kept(remote, missing)
        if missing:
            await manager.bulk_download(missing, create_session=False)
        saved = [item for item in missing if item.downloaded_this_run]
        failures = [item.failure_message or "" for item in missing if not item.downloaded_this_run]
        if remote is not None:
            # A cover already here was left by a hand-over that failed.
            failures.extend(await self._hand_over(remote, [*here, *saved]))
        if failures:
            logger.warning(
                "%d of %d new video covers for user %s were not saved; the first: %s",
                len(failures),
                len(missing) + (len(here) if remote is not None else 0),
                destination.user.id,
                failures[0] or "the download failed",
            )
        elif saved:
            logger.info("Saved %d video covers for user %s", len(saved), destination.user.id)

    @staticmethod
    async def _not_kept(remote: RemoteStore, items: list[DownloadItem]) -> list[DownloadItem]:
        missing: list[DownloadItem] = []

        async def check(item: DownloadItem) -> None:
            if not await remote.has(item.get_filepath()):
                missing.append(item)

        async with aclosing(map_unordered(check, items, limit=4)) as runs:
            async for _ in runs:
                pass
        return missing

    @staticmethod
    async def _hand_over(remote: RemoteStore, items: list[DownloadItem]) -> list[str]:
        """Give covers to the backend that keeps them; returns why any stayed here."""
        from ....offload.client import OffloadError
        from ...download_manager import safe_failure_text

        failures: list[str] = []

        async def keep(item: DownloadItem) -> None:
            try:
                await remote.keep(item.get_filepath())
            except (OffloadError, OSError) as exc:
                failures.append(f"hand-over to the storing backend failed: {safe_failure_text(exc)}")

        async with aclosing(map_unordered(keep, items, limit=2)) as runs:
            async for _ in runs:
                pass
        return failures

    async def _open(self) -> DownloadManager:
        """The downloader, on the route the account's own downloads use."""
        if self._manager is not None:
            return self._manager
        from ....offload.remote import open_offload
        from ...download_manager import DownloadManager
        from ...guest_sessions import is_guest_auth
        from ..download.handler import resolve_proxy_url

        proxy_url = self._route_url
        if not is_guest_auth(self._authed):
            proxy_url = await asyncio.to_thread(resolve_proxy_url, self._authed, self._db_manager())
        self._offload = await self._resources.enter_async_context(
            open_offload(self._config, getattr(self._context, "redis", None))
        )
        manager = DownloadManager(config=self._config, worker_id=0, proxy_url=proxy_url)
        await self._resources.enter_async_context(manager.session_scope())
        self._manager = manager
        return manager

    def _db_manager(self) -> Any:
        managers = self._context.db_managers or {}
        return managers[self._task.site_name.lower()]

    async def _destination(self, user: Any, count: int) -> _Destination | None:
        """The performer's folder, found by every name they are known under."""
        user_id = int(user.id)
        if user_id in self._destinations:
            return self._destinations[user_id]
        from ...drive_selection import DriveSelectionError
        from ..download.handler import DatabaseBackedUser, db_user_alias_usernames, load_db_user
        from ..download.streaming import destination

        db_user = await load_db_user(self._db_manager(), user_id=user_id)
        owner = DatabaseBackedUser(id=user_id, authed=self._authed, site_name=self._task.site_name)
        owner.add_aliases(
            [
                *(name for name in user.get_usernames() if name != str(user_id)),
                getattr(db_user, "username", None),
                *db_user_alias_usernames(db_user),
            ]
        )
        found: _Destination | None = None
        try:
            selection, remote = await destination(
                self._offload,
                user_id=user_id,
                usernames=owner.get_usernames(),
                site_name=self._task.site_name,
                user_manager=self._context.user_manager,
                config=self._config,
                required_space=count * COVER_BYTES_ESTIMATE,
            )
            found = _Destination(owner, selection, remote)
        except DriveSelectionError as exc:
            logger.warning("Nowhere to save video covers for user %s: %s", user_id, exc)
        self._destinations[user_id] = found
        return found


@asynccontextmanager
async def open_video_covers(
    context: TaskRunContext, task: Task, authed: Any, *, route_url: str | None
) -> AsyncGenerator[VideoCovers | None]:
    """Saves covers for ``task``'s scrape, or None while ``save_video_covers`` is off."""
    config = context.config
    if config is None or not config.settings.download_setup.save_video_covers:
        yield None
        return
    async with AsyncExitStack[Any]() as resources:
        yield VideoCovers(
            config=config,
            context=context,
            task=task,
            authed=authed,
            route_url=route_url,
            resources=resources,
        )
