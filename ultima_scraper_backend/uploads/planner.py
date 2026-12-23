"""Turn a performer's selection into parts that fit the accounts' free space.

The manifest is exact: each media's file is found on disk (stored filepaths
first, then the configured download layout) and its real size read. Videos to
be re-encoded are counted at the predicted ratio of their size. Files are
packed in upload order (content type, paid first, oldest first) with first
fit over the parts opened so far, so Part 1 holds the earliest content and
later small files fill gaps. A file is never split. When the given accounts
run out, more parts are planned on accounts to be created automatically, if
allowed, at the host's default quota.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from sqlalchemy import select

from . import accounts as account_store
from .encoding import EncodeOptions, is_video
from .estimate import MediaRow, UploadFilters, load_media, performer_username, site_session
from .layout import render_directory
from .providers import get_provider

logger = logging.getLogger(__name__)

MAX_AUTO_ACCOUNTS = 50
_RESOLVE_CONCURRENCY = 8


@dataclass(slots=True)
class PlanFile:
    media_id: int
    content_type: str
    content_value: str
    media_type: str
    local_path: str
    source_bytes: int
    upload_bytes: int
    encode: bool
    created_at: Any = None


@dataclass(slots=True)
class Space:
    """An account the plan may use. ``free`` None: no fixed limit."""

    account_id: int | None
    free: int | None
    label: str = ""


@dataclass(slots=True)
class PlannedPart:
    number: int
    account_id: int | None
    capacity: int | None
    label: str
    files: list[PlanFile] = field(default_factory=list)
    planned_bytes: int = 0

    def room(self) -> int | None:
        return None if self.capacity is None else self.capacity - self.planned_bytes


@dataclass(slots=True)
class PackResult:
    parts: list[PlannedPart]
    unplaceable: list[PlanFile]
    auto_accounts: int
    shortfall_bytes: int


def pack(
    files: Sequence[PlanFile],
    spaces: Sequence[Space],
    *,
    auto_quota: int | None,
    allow_auto: bool,
    max_auto: int = MAX_AUTO_ACCOUNTS,
) -> PackResult:
    """First fit over opened parts; open the next account when none has room."""
    pending = list(spaces)
    parts: list[PlannedPart] = []
    unplaceable: list[PlanFile] = []
    auto_accounts = 0
    largest_possible = max(
        [s.free for s in spaces if s.free is not None]
        + ([auto_quota] if allow_auto and auto_quota is not None else []),
        default=0,
    )
    unlimited = any(s.free is None for s in spaces) or (allow_auto and auto_quota is None)

    def open_part() -> PlannedPart | None:
        nonlocal auto_accounts
        if pending:
            space = pending.pop(0)
            capacity, account_id, label = space.free, space.account_id, space.label
        elif allow_auto and auto_accounts < max_auto:
            auto_accounts += 1
            capacity = None if auto_quota is None else max(auto_quota - account_store.RESERVE_BYTES, 0)
            account_id, label = None, f"New account {auto_accounts}"
        else:
            return None
        part = PlannedPart(len(parts) + 1, account_id, capacity, label)
        parts.append(part)
        return part

    for item in files:
        if not unlimited and item.upload_bytes > largest_possible:
            unplaceable.append(item)
            continue
        target = next(
            (p for p in parts if p.room() is None or p.room() >= item.upload_bytes),  # type: ignore[operator]
            None,
        )
        while target is None:
            opened = open_part()
            if opened is None:
                break
            if opened.room() is None or opened.room() >= item.upload_bytes:  # type: ignore[operator]
                target = opened
        if target is None:
            unplaceable.append(item)
            continue
        target.files.append(item)
        target.planned_bytes += item.upload_bytes
    parts = [part for part in parts if part.files]
    for number, part in enumerate(parts, start=1):
        part.number = number
    return PackResult(
        parts=parts,
        unplaceable=unplaceable,
        auto_accounts=sum(1 for p in parts if p.account_id is None),
        shortfall_bytes=sum(f.upload_bytes for f in unplaceable),
    )


# ------------------------------------------------------------ files on disk


def _stored_paths(session: Any, media_ids: Sequence[int]) -> dict[int, list[str]]:
    from ultima_scraper_db_archive import FilePathModel

    found: dict[int, list[str]] = {}
    for offset in range(0, len(media_ids), 5000):
        chunk = list(media_ids[offset : offset + 5000])
        rows = session.execute(
            select(FilePathModel.media_id, FilePathModel.filepath, FilePathModel.preview)
            .where(FilePathModel.media_id.in_(chunk))
            .order_by(FilePathModel.media_id, FilePathModel.preview, FilePathModel.id)
        ).all()
        for media_id, filepath, _preview in rows:
            found.setdefault(int(media_id), []).append(str(filepath))
    return found


def _first_file(candidates: list[str]) -> tuple[str, int] | None:
    for candidate in candidates:
        path = Path(candidate)
        try:
            if path.is_file():
                return str(path), path.stat().st_size
        except OSError:
            continue
    return None


@dataclass(slots=True)
class Selection:
    username: str
    rows: list[MediaRow]


def load_selection(site: str, user_id: int, filters: UploadFilters) -> tuple[Selection, dict[int, list[str]]]:
    """Blocking: the selected media and their stored file paths."""
    with site_session(site) as session:
        username = performer_username(session, user_id)
        if username is None:
            raise LookupError(f"No {site} performer {user_id}")
        rows = [row for row in load_media(session, user_id) if filters.selects(row)]
        paths = _stored_paths(session, [row.media_id for row in rows])
    return Selection(username=username, rows=rows), paths


async def resolve_files(
    site: str,
    rows: Sequence[MediaRow],
    stored: dict[int, list[str]],
    encode: EncodeOptions | None,
    config: Any,
) -> tuple[list[PlanFile], list[int]]:
    """Plan files for ``rows`` and the media ids whose file is not on disk."""

    def check(batch: Sequence[MediaRow]) -> list[tuple[MediaRow, tuple[str, int] | None]]:
        return [(row, _first_file(stored.get(row.media_id, []))) for row in batch]

    checked: list[tuple[MediaRow, tuple[str, int] | None]] = []
    batches = [rows[i : i + 500] for i in range(0, len(rows), 500)]
    for result in await asyncio.gather(*(asyncio.to_thread(check, b) for b in batches)):
        checked.extend(result)

    missing_rows = [row for row, found in checked if found is None]
    recovered: dict[int, tuple[str, int]] = {}
    if missing_rows and config is not None:
        from ..api.routes.media import resolve_local_media_file

        gate = asyncio.Semaphore(_RESOLVE_CONCURRENCY)

        async def search(row: MediaRow) -> None:
            async with gate:
                try:
                    path = await resolve_local_media_file(site, row.media_id, config)
                except Exception:  # noqa: BLE001 - counted as missing
                    logger.debug("Resolving media %s failed", row.media_id, exc_info=True)
                    return
                if path is not None and path.is_file():
                    recovered[row.media_id] = (str(path), path.stat().st_size)

        await asyncio.gather(*(search(row) for row in missing_rows))

    files: list[PlanFile] = []
    missing: list[int] = []
    for row, found in checked:
        found = found or recovered.get(row.media_id)
        if found is None:
            missing.append(row.media_id)
            continue
        local_path, size = found
        will_encode = bool(
            encode
            and encode.enabled
            and is_video(Path(local_path))
            and size >= encode.min_source_bytes
        )
        files.append(
            PlanFile(
                media_id=row.media_id,
                content_type=row.content_type,
                content_value=row.content_value,
                media_type=row.media_type,
                local_path=local_path,
                source_bytes=size,
                upload_bytes=int(size * encode.planning_ratio()) if will_encode and encode else size,
                encode=will_encode,
                created_at=row.created_at,
            )
        )
    return files, missing


# --------------------------------------------------------------------- plan


@dataclass(slots=True)
class Plan:
    site: str
    user_id: int
    username: str
    provider: str
    directory_format: str
    result: PackResult
    missing_media_ids: list[int]
    total_files: int


def spaces_for(provider: str, account_ids: list[int] | None) -> list[Space]:
    """Blocking: the usable accounts, most free space first."""
    rows = account_store.usable(provider, account_ids)
    spaces = [Space(row["id"], row["free_bytes"], row["label"] or row["email"] or f"#{row['id']}") for row in rows]
    spaces = [s for s in spaces if s.free is None or s.free > 0]
    return sorted(spaces, key=lambda s: (s.free is not None, -(s.free or 0)))


async def build_plan(
    *,
    site: str,
    user_id: int,
    provider: str,
    filters: UploadFilters,
    directory_format: str,
    encode: EncodeOptions | None,
    account_ids: list[int] | None,
    allow_auto_accounts: bool,
    config: Any,
) -> Plan:
    host = get_provider(provider)
    selection, stored = await asyncio.to_thread(load_selection, site, user_id, filters)
    files, missing = await resolve_files(site, selection.rows, stored, encode, config)
    spaces = await asyncio.to_thread(spaces_for, provider, account_ids)
    result = pack(
        files,
        spaces,
        auto_quota=host.default_quota,
        allow_auto=allow_auto_accounts and host.supports_auto_accounts,
    )
    return Plan(
        site=site,
        user_id=user_id,
        username=selection.username,
        provider=provider,
        directory_format=directory_format,
        result=result,
        missing_media_ids=missing,
        total_files=len(selection.rows),
    )


def remote_location(plan_dir_format: str, *, site: str, user_id: int, username: str, item: PlanFile, part: int) -> tuple[str, str]:
    """(remote directory, remote file name) for a planned file."""
    directory = render_directory(
        plan_dir_format,
        site=site,
        user_id=user_id,
        username=username,
        content_type=item.content_type,
        content_value=item.content_value,
        media_type=item.media_type,
        part=part,
        created_at=item.created_at,
    )
    name = Path(item.local_path).name
    return directory, name


def summary(plan: Plan) -> dict[str, Any]:
    result = plan.result
    return {
        "site": plan.site,
        "user_id": plan.user_id,
        "username": plan.username,
        "provider": plan.provider,
        "directory_format": plan.directory_format,
        "total_files": plan.total_files,
        "planned_files": sum(len(p.files) for p in result.parts),
        "planned_bytes": sum(p.planned_bytes for p in result.parts),
        "source_bytes": sum(f.source_bytes for p in result.parts for f in p.files),
        "encode_files": sum(1 for p in result.parts for f in p.files if f.encode),
        "missing_files": len(plan.missing_media_ids),
        "missing_media_ids": plan.missing_media_ids[:200],
        "auto_accounts_needed": result.auto_accounts,
        "shortfall_bytes": result.shortfall_bytes,
        "unplaceable": [
            {"media_id": f.media_id, "path": f.local_path, "bytes": f.upload_bytes}
            for f in result.unplaceable[:200]
        ],
        "unplaceable_count": len(result.unplaceable),
        "parts": [
            {
                "part_number": p.number,
                "account_id": p.account_id,
                "account_label": p.label,
                "capacity_bytes": p.capacity,
                "planned_bytes": p.planned_bytes,
                "file_count": len(p.files),
                "sample_path": "/".join(
                    remote_location(
                        plan.directory_format,
                        site=plan.site,
                        user_id=plan.user_id,
                        username=plan.username,
                        item=p.files[0],
                        part=p.number,
                    )
                ),
            }
            for p in result.parts
        ],
    }
