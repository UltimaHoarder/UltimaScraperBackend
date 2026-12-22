"""Replace a damaged video on disk with a fresh copy from the site.

The new copy is downloaded next to the damaged file and checked there. Only a
sound copy that isn't smaller takes the old one's place; in every other case
the damaged file stays exactly as it was.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast
from uuid import uuid4

from sqlmodel import select

from ...helpers.media_integrity import FileCheck, check_video

if TYPE_CHECKING:
    from ultima_scraper_api import auth_types

    from ..models import TaskRunContext

logger = logging.getLogger(__name__)

REFUSED_STATUSES = frozenset({401, 403})


@dataclass(frozen=True)
class _DamagedMedia:
    links: list[str]
    #: Every path the archive has for the media, by row id.
    paths: dict[int, Path]


def _load(site_db: Any, media_id: int, auth_id: int) -> _DamagedMedia:
    from ultima_scraper_db_archive import FilePathModel, MediaModel

    from ...api.routes.media import iter_remote_stream_candidates

    with site_db.get_session() as session:
        media = session.get(MediaModel, media_id)
        if media is None:
            raise ValueError(f"Media {media_id} doesn't exist")
        links = [
            candidate.url
            for candidate in iter_remote_stream_candidates(media)
            # media.url doesn't record its account; the caller tries each one.
            if candidate.url == media.url or candidate.auth_id == auth_id
        ]
        rows = session.exec(
            select(FilePathModel).where(FilePathModel.media_id == media_id)
        ).all()
        return _DamagedMedia(links, {row.id: Path(row.filepath) for row in rows})


def _read_back_from_disk(path: Path) -> FileCheck | None:
    """Check what the drive stored rather than what memory still holds."""
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
        os.posix_fadvise(descriptor, 0, 0, os.POSIX_FADV_DONTNEED)
    finally:
        os.close(descriptor)
    return check_video(path)


def _same_file(first: Path, second: Path) -> bool:
    try:
        return first.samefile(second)
    except OSError:
        return False


def _swap_in(copy: Path, target: Path, paths: dict[int, Path]) -> list[int]:
    """Put the copy where the target is, and under every hard link to it."""
    old = target.stat()
    linked = {
        row_id: path
        for row_id, path in paths.items()
        if path != target and _same_file(path, target)
    }
    os.chmod(copy, old.st_mode & 0o7777)
    os.utime(copy, ns=(old.st_atime_ns, old.st_mtime_ns))
    os.replace(copy, target)
    replaced = [row_id for row_id, path in paths.items() if path == target]
    for row_id, path in linked.items():
        link = path.with_name(copy.name)
        try:
            os.link(target, link)
            os.replace(link, path)
        except OSError:
            logger.warning("Could not relink %s to its repaired copy", path, exc_info=True)
            link.unlink(missing_ok=True)
        else:
            replaced.append(row_id)
    return replaced


def _clean_up(copy: Path, staging: set[Path]) -> None:
    """Remove the copy and what a failed download keeps to resume it."""
    for directory in {copy.parent, *staging}:
        for leftover in directory.glob(f"{copy.name}*"):
            leftover.unlink(missing_ok=True)
    for directory in staging:
        with contextlib.suppress(OSError):
            directory.rmdir()


async def repair_media(
    authed: auth_types, context: TaskRunContext, args: dict[str, Any]
) -> dict[str, Any]:
    """Download a damaged video again; says why when it leaves the file as it is."""
    from ...config import UltimaScraperCollectionConfig
    from ...database.factory import MultiSiteDatabaseManager
    from ...database.file_checks import save_file_check
    from ..download_manager import DownloadItem, DownloadManager
    from .download.handler import resolve_proxy_url

    media_id = int(args["media_id"])
    filepath_id = int(args["filepath_id"])
    site = str(context.site or "").strip().lower()
    account: Any = authed.user
    writes = context.database_writes
    if writes is None:
        raise RuntimeError("repair_media requires the database writer")

    def kept(reason: str) -> dict[str, Any]:
        logger.info("Kept the damaged file of media %s: %s", media_id, reason)
        return {"repaired": False, "reason": reason}

    site_db = MultiSiteDatabaseManager().get_or_create_manager(site)
    media = await asyncio.to_thread(_load, site_db, media_id, int(account.id))
    target = media.paths.get(filepath_id)
    found = await asyncio.to_thread(check_video, target) if target is not None else None
    if target is None or found is None:
        return kept("file_not_found")
    if found.status != "damaged":
        await save_file_check(writes, site, media_id, [filepath_id], found)
        return kept("not_damaged")
    if not media.links:
        return kept("no_link")

    copy = target.with_name(f".repair-{uuid4().hex}{target.suffix}")
    config = context.config or UltimaScraperCollectionConfig.load_or_create_default_config()
    proxy_url = await asyncio.to_thread(resolve_proxy_url, authed, site_db)
    reason = "download_failed"
    staging: set[Path] = set()
    try:
        for link in media.links:
            item = DownloadItem(
                url=link, filename=copy.name, directory=copy.parent,
                media_id=media_id, user=cast(Any, account),
            )
            manager = DownloadManager(
                config=config, proxy_url=proxy_url,
                database_writes=writes, database_write_site=site,
                database_write_scope=f"repair-{media_id}",
            )
            try:
                await manager.bulk_download([item], create_session=True)
            finally:
                if (used := item.drm_media_settings.item_directory) is not None:
                    staging.add(used)
            if item.downloaded_this_run:
                break
            if item.http_status in REFUSED_STATUSES:
                reason = "refused"
        else:
            return kept(reason)

        fresh = await asyncio.to_thread(_read_back_from_disk, copy)
        if fresh is None or fresh.size < found.size:
            return kept("smaller_copy")
        if fresh.status == "damaged" and (fresh.size, fresh.damaged_at_seconds) == (
            found.size, found.damaged_at_seconds,
        ):
            # The site's own file is like this, so nothing on disk is broken.
            as_published = FileCheck("unknown", found.size, found.mtime_ns)
            await save_file_check(writes, site, media_id, [filepath_id], as_published)
            return kept("same_on_site")
        if fresh.status != "ok":
            return kept("damaged_copy")
        if not await asyncio.to_thread(found.holds_for, target):
            return kept("file_changed")

        replaced = await asyncio.to_thread(_swap_in, copy, target, media.paths)
        stat = await asyncio.to_thread(target.stat)
        await save_file_check(
            writes, site, media_id, replaced, FileCheck("ok", stat.st_size, stat.st_mtime_ns)
        )
    finally:
        await asyncio.to_thread(_clean_up, copy, staging)
    logger.info("Repaired the damaged file of media %s (%d paths)", media_id, len(replaced))
    return {"repaired": True, "reason": None}
