"""Store what structure checks of downloaded videos found (``file_checks``)."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import TYPE_CHECKING, Any, cast
from uuid import uuid4

from sqlalchemy.dialects.postgresql import insert
from ultima_scraper_db_archive import FileCheckModel, FilePathModel, utcnow

from ..helpers.media_integrity import FileCheck, FileStatus
from .write_queue import DatabaseWriteClient, DatabaseWriteOperation

if TYPE_CHECKING:
    from sqlmodel import Session


def load_file_check(session: Session, filepath_id: int) -> FileCheck | None:
    row = session.get(FileCheckModel, filepath_id)
    if row is None:
        return None
    return FileCheck(
        cast(FileStatus, row.status), row.size, row.mtime_ns, row.damaged_at_seconds
    )


async def save_file_check(
    writes: DatabaseWriteClient,
    site: str,
    media_id: int,
    filepath_ids: Iterable[int],
    check: FileCheck,
) -> None:
    """Record one check for a file, under every path that is that same file."""
    await writes.submit(
        DatabaseWriteOperation.SAVE_FILE_CHECK,
        {
            # The writer keeps one media's commands in order.
            "media_id": media_id,
            "filepath_ids": sorted(set(filepath_ids)),
            "status": check.status,
            "size": check.size,
            "mtime_ns": check.mtime_ns,
            "damaged_at_seconds": check.damaged_at_seconds,
        },
        site=site,
        command_id=f"file-check-v1:{uuid4().hex}",
    )


def upsert_file_check(session: Session, payload: Mapping[str, Any]) -> int:
    """Write a queued check; paths deleted since then are left out."""
    values = {
        "status": str(payload["status"]),
        "size": int(payload["size"]),
        "mtime_ns": int(payload["mtime_ns"]),
        "damaged_at_seconds": payload.get("damaged_at_seconds"),
        "checked_at": utcnow(),
    }
    saved = 0
    for filepath_id in payload["filepath_ids"]:
        if session.get(FilePathModel, int(filepath_id)) is None:
            continue
        session.execute(
            insert(FileCheckModel)
            .values(filepath_id=int(filepath_id), **values)
            .on_conflict_do_update(index_elements=["filepath_id"], set_=values)
        )
        saved += 1
    return saved
