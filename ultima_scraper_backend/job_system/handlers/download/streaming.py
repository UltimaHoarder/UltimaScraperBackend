"""Bounded SQL selection, metadata batches and durable download reports."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncGenerator, Iterable, Mapping
from contextlib import aclosing
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from ....database.media_selection import (
    BoundedPreview,
    MediaSelectionStore,
    page_byte_budget,
    positive_budget,
)
from ....database.write_queue import DatabaseWriteOperation, stable_command_id
from ....helpers.json_values import is_json_array, is_json_object
from ... import drive_reservations
from ...download_manager import DownloadManager, ResourceManager
from ...drive_selection import (
    DriveSelectionError,
    drive_keeps_reserve,
    select_user_destination,
)
from ...models import TaskExecutionError, TaskResult
from .utils import normalise_files

if TYPE_CHECKING:
    from ultima_scraper_backend.config import UltimaScraperCollectionConfig

    from ....database.write_queue import DatabaseWriteClient
    from ....offload.remote import RemoteStore
    from ...drive_selection import UserDirectorySelection
    from ...metadata_models import ContentMetadata, MediaMetadata
    from ...models import Task, TaskRunContext
    from .handler import DatabaseBackedUser as _DatabaseBackedUserType

logger = logging.getLogger(__name__)


def _writes(context: TaskRunContext) -> DatabaseWriteClient:
    if context.database_writes is None:
        raise RuntimeError("Media selection needs this worker's database writer")
    return context.database_writes


async def _write(
    writer: DatabaseWriteClient, spec: Mapping[str, Any], **payload: Any
) -> dict[str, Any]:
    payload["spec"] = spec
    return await writer.submit(
        DatabaseWriteOperation.UPDATE_MEDIA_SELECTION,
        payload,
        site=spec["site"],
        command_id=stable_command_id(
            "media-selection-v1",
            spec["selection_id"],
            json.dumps(payload, sort_keys=True, separators=(",", ":")),
        ),
    )


async def _archive_selection(
    writer: DatabaseWriteClient,
    spec: Mapping[str, Any],
    *,
    user_id: int,
    content_type: str,
    batch_size: int,
    max_items: int | None = None,
    content_ids: list[int] | None = None,
) -> None:
    cursor: Any = None
    count = 0
    while max_items is None or count < max_items:
        limit = batch_size if max_items is None else min(batch_size, max_items - count)
        page = await _write(
            writer,
            spec,
            action="archive_page",
            user_id=user_id,
            content_type=content_type,
            limit=limit,
            cursor=cursor,
            content_ids=content_ids,
        )
        if not page["count"]:
            break
        count += page["count"]
        cursor = page["cursor"]


async def prepare_download_selection(
    task: Task,
    context: TaskRunContext,
    spec: Mapping[str, Any],
    *,
    content_type: str,
    batch_size: int,
    max_bytes: int,
) -> dict[str, Any]:
    """Merge dependency selections in SQL, or stage the requested archive pages."""
    writer = _writes(context)
    selected = False
    for dependency in task.depends_on:
        output = await context.storage.get_task_output(context.job.job_id, dependency)
        if not is_json_object(output):
            continue
        reference = output.get("media_selection")
        if is_json_object(reference):
            if len(task.depends_on) == 1:
                return await _write(
                    writer,
                    spec,
                    action="adopt",
                    source_id=reference["selection_id"],
                    source_task_id=dependency,
                )
            selected = True  # An explicitly empty scrape must stay empty.
            after: int = 0
            while True:
                page = await _write(
                    writer,
                    spec,
                    action="copy_page",
                    source_id=reference["selection_id"],
                    source_task_id=dependency,
                    user_id=int(task.user_id),
                    content_type=content_type,
                    after=after,
                    limit=batch_size,
                    max_bytes=max_bytes,
                )
                if page["cursor"] is None:
                    break
                after = page["cursor"]
            continue
        # Previously queued tasks already contain a legacy full Redis blob. Drain
        # that format without creating another whole-profile ID/URL mapping.
        raw = output.get("media_urls", output.get("content_by_auth"))
        if not (is_json_object(raw) or is_json_array(raw)):
            continue
        entries = normalise_files(raw)
        for start in range(0, len(entries), batch_size):
            batch = entries[start : start + batch_size]
            ids = sorted(
                {
                    int(content_id)
                    for entry in batch
                    if (content_id := entry.get("content_id")) is not None
                }
            )
            if not ids:
                continue
            selected = True
            await _archive_selection(
                writer,
                spec,
                user_id=int(task.user_id),
                content_type=content_type,
                batch_size=batch_size,
                content_ids=ids,
            )
            urls = [
                {"media_id": int(media_id), "url": str(url)}
                for entry in batch
                if (media_id := entry.get("media_id")) and (url := entry.get("url"))
            ]
            if urls:
                await _write(
                    writer,
                    spec,
                    action="legacy_urls",
                    user_id=int(task.user_id),
                    content_type=content_type,
                    rows=urls,
                )
    if not selected:
        await _archive_selection(
            writer,
            spec,
            user_id=int(task.user_id),
            content_type=content_type,
            batch_size=batch_size,
            max_items=task.payload.max_items,
            content_ids=task.payload.media_ids,
        )
    return await _write(writer, spec, action="seal")


async def prepare_paid_feed_selection(
    task: Task, context: TaskRunContext, spec: Mapping[str, Any]
) -> dict[str, Any]:
    """A paid download consumes exactly its completed producer's selection."""
    if len(task.depends_on) != 1:
        raise ValueError("Paid-feed downloads require one scrape dependency")
    dependency = task.depends_on[0]
    output = await context.storage.get_task_output(context.job.job_id, dependency)
    reference = output.get("media_selection") if is_json_object(output) else None
    if not is_json_object(reference) or not reference.get("selection_id"):
        raise ValueError("Paid-feed scrape has no durable media selection")
    return await _write(
        _writes(context),
        spec,
        action="adopt",
        source_id=reference["selection_id"],
        source_task_id=dependency,
    )


async def _paid_download_targets(
    store: MediaSelectionStore,
    selection_id: str,
    *,
    db_manager: Any,
    authed: Any,
    site_name: str,
    batch_size: int,
) -> AsyncGenerator[tuple[_DatabaseBackedUserType, Any, str]]:
    from .handler import DatabaseBackedUser, db_user_alias_usernames, load_db_user

    after: tuple[Any, ...] | None = None
    while True:
        page = await asyncio.to_thread(
            store.download_target_page, selection_id, after=after, limit=batch_size
        )
        if not page:
            return
        for user_id, content_type in page:
            # No API/cache-wide user materialization: paid signatures were saved
            # by the producer, and identity/aliases come from the canonical DB.
            db_user = await load_db_user(db_manager, user_id=user_id)
            if db_user is None:
                raise TaskExecutionError(
                    f"Paid-feed user {user_id} is absent from the archive"
                )
            user = DatabaseBackedUser(id=user_id, authed=authed, site_name=site_name)
            user.add_aliases(
                [getattr(db_user, "username", None), *db_user_alias_usernames(db_user)]
            )
            yield user, db_user, content_type
        after = page[-1]


def _already_downloaded(media: MediaMetadata) -> bool:
    """The archive already holds this media (SQL page rows carry ``downloaded``)."""
    return bool(media.__raw__.get("downloaded"))


def _estimated_bytes(media: MediaMetadata) -> int:
    size = int(media.size or 0)
    if size > 0:
        return size
    drm = media.drm_media
    if drm is None:
        return 0
    return sum(int(getattr(drm, name, 0) or 0) for name in ("video_size", "audio_size"))


async def _admit_within_budget(
    context: TaskRunContext,
    task: Task,
    spec: Mapping[str, Any],
    page: list[ContentMetadata],
    budget: int,
) -> tuple[list[ContentMetadata], dict[int, int], int]:
    """Keep media already downloaded, and new media while the job's budget lasts.

    Returns the kept page, the admitted new media with the bytes reserved for
    each, and how many media were left out.
    """
    new = [media for content in page for media in content.medias if not _already_downloaded(media)]
    if not new:
        return page, {}, 0
    payload = {
        "action": "claim",
        "job_id": context.job.job_id,
        "budget_bytes": int(budget),
        "media": [[int(media.media_id), _estimated_bytes(media)] for media in new],
    }
    claimed = await _writes(context).submit(
        DatabaseWriteOperation.DOWNLOAD_BYTE_BUDGET,
        payload,
        site=spec["site"],
        command_id=stable_command_id(
            "download-budget-claim-v1",
            task.task_id,
            json.dumps(payload, sort_keys=True, separators=(",", ":")),
        ),
    )
    accepted = {int(media_id) for media_id in claimed.get("admitted") or ()}
    admitted = {
        int(media.media_id): _estimated_bytes(media)
        for media in new
        if int(media.media_id) in accepted
    }
    kept: list[ContentMetadata] = []
    refused = 0
    for content in page:
        medias = [
            media
            for media in content.medias
            if _already_downloaded(media) or int(media.media_id) in admitted
        ]
        refused += len(content.medias) - len(medias)
        if medias:
            content.medias = medias
            kept.append(content)
    if refused:
        logger.info(
            "Job %s download budget is spent: left out %d new media of task %s",
            context.job.job_id, refused, task.task_id,
        )
    return kept, admitted, refused


def failed_results(
    download_results: Iterable[Mapping[str, Any]],
) -> list[Mapping[str, Any]]:
    """The rows worth reporting: failures, and skips for a reason other than a kept file."""
    return [
        result
        for result in download_results
        if result.get("status") == "failed"
        or (
            result.get("status") == "skipped"
            and any(
                isinstance(error, Mapping) and error.get("reason") != "already_exists"
                for error in result.get("errors") or []
            )
        )
    ]


async def _charge_budget(
    context: TaskRunContext,
    task: Task,
    spec: Mapping[str, Any],
    admitted: dict[int, int],
    download_results: Iterable[Mapping[str, Any]],
) -> None:
    """Correct the job's total from the estimates to the bytes written."""
    written = sum(
        int(result.get("bytes_written") or 0)
        for result in download_results
        if result.get("status") == "downloaded"
        and int(result.get("media_id") or 0) in admitted
    )
    delta = written - sum(admitted.values())
    if delta == 0:
        return
    payload = {
        "action": "charge",
        "job_id": context.job.job_id,
        "delta": delta,
        "media": sorted(admitted),
    }
    await _writes(context).submit(
        DatabaseWriteOperation.DOWNLOAD_BYTE_BUDGET,
        payload,
        site=spec["site"],
        command_id=stable_command_id(
            "download-budget-charge-v1",
            task.task_id,
            json.dumps(payload, sort_keys=True, separators=(",", ":")),
        ),
    )


class _SpaceReservation:
    """The drive space this task reserved for what it still has to write: on
    this host, or on the backend that keeps its files (see drive_reservations)."""

    def __init__(self, key: str) -> None:
        self.key = key
        self.remote: RemoteStore | None = None

    async def consume(self, written: int) -> None:
        if written <= 0:
            return
        try:
            if self.remote is not None:
                await self.remote.client.reservation(self.key, written=written)
            else:
                await asyncio.to_thread(drive_reservations.consume, self.key, written)
        except Exception:
            logger.warning("Could not count down the space reserved for %s", self.key, exc_info=True)

    async def release(self) -> None:
        try:
            if self.remote is not None:
                await self.remote.client.reservation(self.key, release=True)
            await asyncio.to_thread(drive_reservations.release, self.key)
        except Exception:
            # It expires on its own (drive_reservations.EXPIRY_SECONDS).
            logger.warning("Could not release the space reserved for %s", self.key, exc_info=True)


async def download_selected_media(
    *,
    context: TaskRunContext,
    config: UltimaScraperCollectionConfig,
    task: Task,
    user: Any,
    db_user: Any,
    db_manager: Any,
    authed: Any,
    content_type: str,
    resolved_auth_id: int | None,
) -> TaskResult:
    """Download into this backend's drives, or for another backend to keep."""
    from ....offload.remote import open_offload

    reservation = _SpaceReservation(str(task.task_id))
    async with open_offload(config, getattr(context, "redis", None)) as offload:
        try:
            return await _download_selected_media(
                context=context,
                config=config,
                task=task,
                user=user,
                db_user=db_user,
                db_manager=db_manager,
                authed=authed,
                content_type=content_type,
                resolved_auth_id=resolved_auth_id,
                offload=offload,
                reservation=reservation,
            )
        finally:
            await reservation.release()


async def destination(
    offload: Any,
    reservation: _SpaceReservation | None = None,
    *,
    user_id: int,
    usernames: list[str],
    site_name: str,
    user_manager: Any,
    config: UltimaScraperCollectionConfig,
    required_space: int,
    ignore_space_requirements: bool = False,
) -> tuple[UserDirectorySelection, Any]:
    """This backend's drive for a performer, or the owner's when it has none.

    With a ``reservation``, the space the task needs is held on that drive."""
    key = None if reservation is None else reservation.key
    if offload is None:
        selection = await asyncio.to_thread(
            select_user_destination,
            user_id=user_id,
            usernames=usernames,
            site_name=site_name,
            user_manager=user_manager,
            config=config,
            required_space=required_space,
            ignore_space_requirements=ignore_space_requirements,
            reservation_key=key,
        )
        return selection, None
    from ....offload.client import OffloadError

    try:
        remote = await offload.destination(
            site_name=site_name,
            user_id=user_id,
            usernames=list(usernames),
            required_space=required_space,
            ignore_space_requirements=ignore_space_requirements,
            reservation_key=key,
        )
    except OffloadError as exc:
        raise DriveSelectionError(str(exc)) from exc
    if reservation is not None:
        reservation.remote = remote
    return remote.selection, remote


async def drive_for_next_page(
    selection: UserDirectorySelection,
    remote: Any,
    page: Iterable[Any],
    *,
    offload: Any,
    reservation: _SpaceReservation | None,
    config: UltimaScraperCollectionConfig,
    ignore_space_requirements: bool,
    user_id: int,
    usernames: list[str],
    site_name: str,
    user_manager: Any,
) -> tuple[UserDirectorySelection, Any]:
    """The drive the next page goes to: the current one while it keeps its reserve,
    else the performer moves on to a drive with room.

    The drive is picked when the task starts, for the bytes it knows of; sites
    often give no sizes, so that check can pass with nothing to hold back, and
    the drive then fills while the task downloads."""
    if offload is not None or ignore_space_requirements:
        return selection, remote
    page_bytes = sum(
        max(int(getattr(media, "size", 0) or 0), 0)
        for content in page
        for media in getattr(content, "medias", ())
    )
    key = None if reservation is None else reservation.key
    if await asyncio.to_thread(
        drive_keeps_reserve,
        config.settings.download_setup,
        selection.root,
        page_bytes,
        exclude_reservation=key,
    ):
        return selection, remote
    full = selection.root
    selection, remote = await destination(
        offload,
        reservation,
        user_id=user_id,
        usernames=usernames,
        site_name=site_name,
        user_manager=user_manager,
        config=config,
        required_space=page_bytes,
    )
    logger.info(
        "%s reached its reserve; %s downloads for user %s continue on %s",
        full,
        site_name,
        user_id,
        selection.root,
    )
    return selection, remote


async def _download_selected_media(
    *,
    task: Task,
    context: TaskRunContext,
    user: Any,
    db_user: Any,
    db_manager: Any,
    authed: Any,
    config: UltimaScraperCollectionConfig,
    content_type: str,
    resolved_auth_id: int | None,
    offload: Any,
    reservation: _SpaceReservation,
) -> TaskResult:
    from .handler import (
        download_content_batch,
        proxy_route_fields,
        resolve_proxy_url,
    )

    paid_feed = bool(getattr(task.payload, "paid_content_feed", False))
    # Guest IDs identify ephemeral API sessions, not archive account scopes.
    # Keep the producer's unauthenticated scope when adopting its selection.
    selection_auth_id = None if bool(getattr(authed, "guest", False)) else resolved_auth_id
    user_id = int(user.id) if user is not None else 0
    proxy_url = await asyncio.to_thread(resolve_proxy_url, authed, db_manager)
    # The route shows while the selection is prepared, before any progress.
    task.result = TaskResult(
        success=True,
        message="Preparing the download",
        output={},
        metrics=proxy_route_fields(proxy_url),
    )
    await context.storage.persist_task(job_id=context.job.job_id, task=task)
    resources = ResourceManager.from_config(config, proxy_url=proxy_url)
    batch_size = positive_budget(
        "ULTIMA_DOWNLOAD_BATCH_SIZE", resources.get_file_concurrency()
    )
    max_bytes = page_byte_budget()
    spec = {
        "selection_id": uuid4().hex,
        "job_id": context.job.job_id,
        "task_id": task.task_id,
        "site": task.site_name.lower(),
        "auth_id": selection_auth_id,
    }
    if paid_feed:
        prepared = await prepare_paid_feed_selection(task, context, spec)
    else:
        prepared = await prepare_download_selection(
            task,
            context,
            spec,
            content_type=content_type,
            batch_size=batch_size,
            max_bytes=max_bytes,
        )
    input_selection_id = prepared["selection_id"]
    spec["input_selection_id"] = input_selection_id
    store = MediaSelectionStore(db_manager.get_session)
    selection = None
    remote = None
    if paid_feed:
        totals = await asyncio.to_thread(store.feed_download_totals, input_selection_id)
    else:
        if user is None:
            raise TaskExecutionError("A performer download needs its performer")
        totals = await asyncio.to_thread(
            store.download_totals,
            input_selection_id,
            user_id=user_id,
            content_type=content_type,
            auth_id=selection_auth_id,
        )
        selection, remote = await destination(
            offload,
            reservation,
            user_id=user_id,
            usernames=user.get_usernames(),
            site_name=task.site_name,
            user_manager=context.user_manager,
            config=config,
            required_space=totals.get("missing_bytes", totals["bytes"]),
            ignore_space_requirements=bool(task.payload.ignore_space_requirements),
        )
    manager = DownloadManager(
        config=config,
        worker_id=0,
        proxy_url=proxy_url,
        database_writes=context.database_writes,
        database_write_site=task.site_name,
        database_write_scope=task.task_id,
    )
    from ...shared_media import shared_media_copies

    # Media already saved under another post, story or message is linked, not fetched.
    manager.find_existing_copy = shared_media_copies(db_manager, config)
    preview_limit = positive_budget(
        "ULTIMA_TASK_RESULT_PREVIEW_MAX_ENTRIES", batch_size
    )
    preview_bytes = positive_budget("ULTIMA_TASK_RESULT_PREVIEW_MAX_BYTES", max_bytes)
    previews = {
        kind: BoundedPreview(limit=preview_limit, max_bytes=preview_bytes)
        # "errors" keeps every failed row findable, however far into the task it is.
        for kind in ("files", "download_results", "errors")
    }
    counters = {
        key: 0
        for key in (
            "items_processed",
            "bytes_written",
            "bytes_transferred",
            "valid_items",
            "skipped_items",
            "successful",
            "downloads_completed",
            "failed",
            "skipped",
            "progress_units",
            "staging_fallback_items",
        )
    }
    counters.update(
        total_items=totals["count"],
        expected_bytes=totals["bytes"],
        progress_total=totals["count"] + totals.get("drm", 0),
    )
    # A job-wide budget for new media (database/download_budget.py).
    byte_budget = getattr(task.payload, "download_byte_budget", None)
    if byte_budget is not None:
        counters["budget_skipped"] = 0
    failure_breakdown: dict[str, int] = {}
    staging_directories: set[str] = set()
    after = 0

    def outcome() -> TaskResult:
        return TaskResult(
            success=True,
            message=(
                f"Downloaded {counters['successful']} paid-feed file(s)"
                if paid_feed or selection is None
                else f"Downloaded {counters['successful']} file(s) to {selection.root}"
            ),
            output={
                "files": previews["files"].values,
                "download_results": previews["download_results"].values,
                "files_total": previews["files"].count,
                "download_results_total": previews["download_results"].count,
                "download_errors": previews["errors"].values,
                "download_errors_total": previews["errors"].count,
                "media_evidence": spec,
                "failure_breakdown": dict(failure_breakdown),
                "selected_staging_directories": sorted(staging_directories),
                "staging_fallback_items": counters["staging_fallback_items"],
                **proxy_route_fields(proxy_url),
            },
            metrics={
                **counters,
                "items_total": counters["total_items"],
                "selected_drive": str(selection.root)
                if selection is not None
                else None,
                "selected_directory_format": str(selection.directory_format)
                if selection is not None
                else None,
                "selected_staging_directory": next(iter(staging_directories))
                if len(staging_directories) == 1
                else None,
                "selected_staging_directory_count": len(staging_directories),
                "success_rate": counters["successful"] / counters["valid_items"] * 100
                if counters["valid_items"]
                else 0.0,
                **proxy_route_fields(proxy_url),
            },
        )

    async def targets() -> AsyncGenerator[tuple[Any, Any, str]]:
        if not paid_feed:
            yield user, db_user, content_type
            return
        async with aclosing(
            _paid_download_targets(
                store,
                input_selection_id,
                db_manager=db_manager,
                authed=authed,
                site_name=task.site_name,
                batch_size=positive_budget(
                    "ULTIMA_DOWNLOAD_TARGET_BATCH_SIZE", batch_size
                ),
            )
        ) as pairs:
            async for pair in pairs:
                yield pair

    task.result = outcome()
    await context.storage.persist_task(job_id=context.job.job_id, task=task)
    async with manager.session_scope(), aclosing(targets()) as target_stream:
        async for target_user, target_db_user, target_content_type in target_stream:
            user_id = int(target_user.id)
            if paid_feed:
                target_totals = await asyncio.to_thread(
                    store.download_totals,
                    input_selection_id,
                    user_id=user_id,
                    content_type=target_content_type,
                    auth_id=selection_auth_id,
                )
                selection, remote = await destination(
                    offload,
                    reservation,
                    user_id=user_id,
                    usernames=target_user.get_usernames(),
                    site_name=task.site_name,
                    user_manager=context.user_manager,
                    config=config,
                    required_space=target_totals.get("missing_bytes", target_totals["bytes"]),
                    ignore_space_requirements=bool(
                        task.payload.ignore_space_requirements
                    ),
                )
            after = 0
            while True:
                page = await asyncio.to_thread(
                    store.download_page,
                    input_selection_id,
                    user_id=user_id,
                    content_type=target_content_type,
                    auth_id=selection_auth_id,
                    after=after,
                    limit=batch_size,
                    max_bytes=max_bytes,
                )
                if not page:
                    break
                after = max(
                    media.media_id for content in page for media in content.medias
                )
                admitted = {}
                if byte_budget is not None:
                    page, admitted, refused = await _admit_within_budget(
                        context, task, spec, page, byte_budget
                    )
                    if refused:
                        for key in ("budget_skipped", "items_processed", "skipped", "progress_units"):
                            counters[key] += refused
                    if not page:
                        task.result = outcome()
                        await context.storage.persist_task(job_id=context.job.job_id, task=task)
                        continue
                if selection is None:
                    raise TaskExecutionError("No download destination was selected")
                selection, remote = await drive_for_next_page(
                    selection,
                    remote,
                    page,
                    offload=offload,
                    reservation=reservation,
                    config=manager.config,
                    ignore_space_requirements=bool(task.payload.ignore_space_requirements),
                    user_id=user_id,
                    usernames=target_user.get_usernames(),
                    site_name=task.site_name,
                    user_manager=context.user_manager,
                )
                result = await download_content_batch(
                    task=task,
                    context=context,
                    user=target_user,
                    db_user=target_db_user,
                    authed=authed,
                    config=config,
                    content_metadatas=page,
                    content_type=target_content_type,
                    destination_selection=selection,
                    remote_store=remote,
                    download_manager=manager,
                    aggregate=counters,
                    evidence_spec=spec,
                    proxy_url=proxy_url,
                )
                await reservation.consume(int(result.metrics.get("bytes_written", 0) or 0))
                output: dict[str, Any] = result.output or {}
                if admitted:
                    await _charge_budget(
                        context, task, spec, admitted, output.get("download_results", [])
                    )
                page_values = {
                    "files": output.get("files", []),
                    "download_results": output.get("download_results", []),
                    "errors": failed_results(output.get("download_results", [])),
                }
                categories = [
                    {
                        "kind": kind,
                        "offset": preview.count,
                        "values": page_values[kind],
                    }
                    for kind, preview in previews.items()
                ]
                await _write(
                    _writes(context),
                    spec,
                    action="evidence",
                    categories=categories,
                )
                for kind, preview in previews.items():
                    preview.extend(page_values[kind])
                for key in counters:
                    if key not in {"total_items", "expected_bytes", "progress_total"}:
                        counters[key] += int(result.metrics.get(key, 0))
                # The no-valid-files branch has only skip counts, so include those in progress.
                if "items_processed" not in result.metrics:
                    skipped = int(result.metrics.get("skipped_items", 0))
                    counters["items_processed"] += skipped
                    counters["skipped"] += skipped
                    counters["progress_units"] += skipped
                for reason, count in output.get("failure_breakdown", {}).items():
                    failure_breakdown[reason] = failure_breakdown.get(reason, 0) + int(
                        count
                    )
                staging_directories.update(
                    output.get("selected_staging_directories", [])
                )
                task.result = outcome()
                await context.storage.persist_task(job_id=context.job.job_id, task=task)
    return outcome()
