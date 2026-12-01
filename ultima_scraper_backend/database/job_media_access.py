"""What a hosted front end's job scraped and downloaded, kept until it is read.

Jobs created with a ``download_byte_budget`` (UltimaScraperWeb's) record, in
``management``:

- ``job_media_access``: each media the job's scrape returned to its account,
  per content it was in. Locked media (no URL and no DRM manifest) are left
  out, so an account never gains the archive's copy of media it can't open.
- ``job_media_attribution``: media this job's download first put on disk, with
  the bytes written.
- ``job_media_records``: one header per job, with when the front end
  acknowledged it.

A reader pages a job's rows by ``seq``, which is drawn again when a row is
added and when its media becomes downloaded (by this job or any other). That
is only safe if a job's rows become visible in ``seq`` order. So writers stage
rows on the session, and :func:`flush` writes them right before commit while
holding a transaction lock per job, taken in one sorted order: one job's
writers commit one after another, and a lock holder waits for nothing but a
lock later in that order, so they cannot deadlock.

Job deletion leaves these rows alone. :func:`prune` removes them once the job
is acknowledged and gone, or 30 days after it started.
"""

from __future__ import annotations

import hashlib
import os
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import timedelta
from typing import TYPE_CHECKING, Any

from sqlalchemy import CursorResult, Result, RowMapping, func, select, text, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from ..helpers.errors import UnsupportedObjectError

if TYPE_CHECKING:
    from ultima_scraper_db_archive.global_db import (
        JobMediaAccessModel,
        JobMediaAttributionModel,
        JobMediaRecordModel,
    )

_PENDING = "job_media_access_pending"
CONTENT_TYPES = frozenset({"posts", "archived_posts", "stories", "messages", "mass_messages"})
MAX_UNACKED_AGE = timedelta(days=30)
_NEXT_SEQ = text("nextval('management.job_media_access_seq')")
_SITE_KEY = re.compile(r"^[a-z][a-z0-9_]*$")


def _models() -> tuple[
    type[JobMediaRecordModel], type[JobMediaAccessModel], type[JobMediaAttributionModel]
]:
    from ultima_scraper_db_archive.global_db import (
        JobMediaAccessModel,
        JobMediaAttributionModel,
        JobMediaRecordModel,
    )

    return JobMediaRecordModel, JobMediaAccessModel, JobMediaAttributionModel


def _viewable(media: Mapping[str, Any]) -> bool:
    return bool(media.get("url") or media.get("drm_payload"))


def access_rows(items: Iterable[Mapping[str, Any]], content_type: str) -> list[dict[str, Any]]:
    """Rows for serialized scrape items (see ``serialize_content_write_item``).

    ``content_type`` is as ``task_media_selections`` stores it.
    """
    if content_type not in CONTENT_TYPES:
        return []
    return [
        {
            "media_id": int(media["id"]),
            "content_type": content_type,
            "content_id": int(item["id"]),
            "performer_id": int(item["user_id"]) if item.get("user_id") is not None else None,
        }
        for item in items
        for media in item.get("media") or ()
        if _viewable(media)
    ]


@dataclass(frozen=True)
class _StagedAccess:
    job_id: str
    site: str
    auth_user_id: int
    rows: list[dict[str, Any]]


@dataclass(frozen=True)
class _StagedDownloads:
    job_id: str | None
    site: str
    auth_user_id: int | None
    media_ids: list[int]
    media_bytes: dict[int, int]


def _staged(session: Session) -> list[_StagedAccess | _StagedDownloads]:
    staged: list[_StagedAccess | _StagedDownloads] = session.info.setdefault(_PENDING, [])
    return staged


def stage_access(
    session: Session,
    *,
    job_id: str,
    site: str,
    auth_user_id: int,
    rows: Sequence[dict[str, Any]],
) -> None:
    """Queue rows a job's scrape returned; :func:`flush` writes them."""
    _staged(session).append(
        _StagedAccess(str(job_id), site.lower(), int(auth_user_id), list(rows))
    )


def stage_downloads(
    session: Session,
    *,
    site: str,
    newly_downloaded: Sequence[int],
    job_id: str | None = None,
    auth_user_id: int | None = None,
    media_bytes: Mapping[Any, Any] | None = None,
) -> None:
    """Queue media that just became downloaded.

    Every recorded job that saw them gets its rows re-sequenced. With
    ``job_id``, those this job wrote (``media_bytes``: bytes actually on disk)
    are attributed to it.
    """
    if newly_downloaded:
        _staged(session).append(
            _StagedDownloads(
                None if job_id is None else str(job_id),
                site.lower(),
                None if auth_user_id is None else int(auth_user_id),
                [int(media) for media in newly_downloaded],
                {int(media): int(size) for media, size in (media_bytes or {}).items()},
            )
        )


def _lock_key(job_id: str) -> int:
    digest = hashlib.sha256(f"job_media_access:{job_id}".encode()).digest()
    return int.from_bytes(digest[:8], "big", signed=True)


def flush(session: Session) -> None:
    """Write staged rows; call right before the transaction commits."""
    pending: list[_StagedAccess | _StagedDownloads] | None = session.info.pop(_PENDING, None)
    if not pending or session.get_bind().dialect.name != "postgresql":
        return
    record, access, attribution = _models()
    downloads = [entry for entry in pending if isinstance(entry, _StagedDownloads)]
    flipped: dict[str, set[int]] = {}
    for entry in downloads:
        flipped.setdefault(entry.site, set()).update(entry.media_ids)
    jobs = {entry.job_id for entry in pending if entry.job_id is not None}
    for site, media in flipped.items():
        jobs.update(
            session.execute(
                select(access.job_id)
                .where(access.site == site, access.media_id.in_(sorted(media)))
                .distinct()
            ).scalars()
        )
    for key in sorted({_lock_key(job_id) for job_id in jobs}):
        session.execute(text("SELECT pg_advisory_xact_lock(:key)"), {"key": key})

    owners = sorted({entry.job_id for entry in pending if entry.job_id is not None})
    if owners:
        session.execute(
            insert(record).values([{"job_id": job_id} for job_id in owners]).on_conflict_do_nothing()
        )
    rows = [
        {"job_id": entry.job_id, "site": entry.site, "auth_user_id": entry.auth_user_id, **row}
        for entry in pending
        if isinstance(entry, _StagedAccess)
        for row in entry.rows
    ]
    if rows:
        # Seeing a media again in the same job changes nothing a reader needs.
        session.execute(insert(access).on_conflict_do_nothing(), rows)
    caused = [
        {
            "job_id": entry.job_id,
            "site": entry.site,
            "media_id": media,
            "auth_user_id": entry.auth_user_id,
            "bytes_on_disk": entry.media_bytes[media],
        }
        for entry in downloads
        if entry.job_id is not None
        for media in entry.media_ids
        if entry.media_bytes.get(media, 0) > 0
    ]
    if caused:
        session.execute(insert(attribution).on_conflict_do_nothing(), caused)
    for site, media in flipped.items():
        # Any job that saw these media must hear they are now on disk.
        session.execute(
            update(access)
            .where(access.site == site, access.media_id.in_(sorted(media)))
            .values(seq=_NEXT_SEQ)
            .execution_options(synchronize_session=False)
        )


def job_state(session: Session, job_id: str) -> str | None:
    state: str | None = session.execute(
        text("SELECT state FROM management.execution_runs WHERE run_id = :job"), {"job": job_id}
    ).scalar_one_or_none()
    return state


def _site_details(
    session: Session, site: str, media_ids: list[int], performer_ids: list[int]
) -> tuple[dict[int, RowMapping], dict[int, str]]:
    if not _SITE_KEY.match(site):
        raise ValueError(f"Invalid site key {site!r}")
    schema = session.get_bind().dialect.identifier_preparer.quote(site)
    media: dict[int, RowMapping] = {
        row["id"]: row
        for row in session.execute(
            text(
                f"""
                SELECT m.id, m.user_id, m.category, m.size, coalesce(m.downloaded, false) AS downloaded,
                       f.filepath
                  FROM {schema}.media m
                  LEFT JOIN LATERAL (
                        SELECT fp.filepath FROM {schema}.filepaths fp
                         WHERE fp.media_id = m.id
                         ORDER BY fp.downloaded DESC, fp.id DESC
                         LIMIT 1
                  ) f ON true
                 WHERE m.id = ANY(:ids)
                """
            ),
            {"ids": media_ids},
        ).mappings()
    }
    performers = set(performer_ids) | {row["user_id"] for row in media.values() if row["user_id"]}
    usernames: dict[int, str] = {
        row.id: row.username
        for row in session.execute(
            text(f"SELECT id, username FROM {schema}.users WHERE id = ANY(:ids)"),
            {"ids": sorted(performers)},
        )
    }
    return media, usernames


def read_page(
    session: Session, *, job_id: str, after_seq: int, limit: int
) -> dict[str, Any] | None:
    """A page of the job's rows after ``after_seq``; None for an unknown job."""
    record, access, attribution = _models()
    state = job_state(session, job_id)
    if session.get(record, job_id) is None and state is None:
        return None
    rows = session.execute(
        select(access)
        .where(access.job_id == job_id, access.seq > after_seq)
        .order_by(access.seq)
        .limit(limit + 1)
    ).scalars().all()
    page = rows[:limit]
    by_site: dict[str, list[JobMediaAccessModel]] = {}
    for row in page:
        by_site.setdefault(row.site, []).append(row)
    details: dict[
        str,
        tuple[dict[int, RowMapping], dict[int, str], dict[int, JobMediaAttributionModel]],
    ] = {}
    for site, site_rows in by_site.items():
        media_ids = sorted({row.media_id for row in site_rows})
        media, usernames = _site_details(
            session, site, media_ids, [row.performer_id for row in site_rows if row.performer_id]
        )
        caused = {
            item.media_id: item
            for item in session.execute(
                select(attribution).where(
                    attribution.job_id == job_id,
                    attribution.site == site,
                    attribution.media_id.in_(media_ids),
                )
            ).scalars()
        }
        details[site] = (media, usernames, caused)
    items: list[dict[str, Any]] = []
    for row in page:
        media, usernames, caused = details[row.site]
        found: Mapping[Any, Any] = media.get(row.media_id) or {}
        performer: int | None = row.performer_id or found.get("user_id")
        filepath: str | None = found.get("filepath")
        attributed = caused.get(row.media_id)
        items.append(
            {
                "seq": row.seq,
                "media_id": row.media_id,
                "performer_id": performer,
                "performer_username": (
                    usernames.get(performer) if performer is not None else None
                ),
                "content_type": row.content_type,
                "content_id": row.content_id,
                "media_type": found.get("category"),
                "filename": os.path.basename(filepath) if filepath else None,
                "filepath": filepath,
                "size": found.get("size"),
                "downloaded": bool(found.get("downloaded", False)),
                "caused_download": attributed is not None,
                "bytes_on_disk": attributed.bytes_on_disk if attributed else None,
                "downloaded_at": attributed.downloaded_at if attributed else None,
            }
        )
    return {
        "items": items,
        "next_after_seq": items[-1]["seq"] if items else after_seq,
        "has_more": len(rows) > limit,
        "job_status": state or "deleted",
    }


def ack(session: Session, job_id: str) -> bool:
    """Mark the job's rows read; False for an unknown job."""
    record, _, _ = _models()
    if session.get(record, job_id) is None and job_state(session, job_id) is None:
        return False
    statement = insert(record).values(job_id=job_id, acked_at=func.now())
    session.execute(
        statement.on_conflict_do_update(
            index_elements=[record.job_id],
            set_={"acked_at": func.coalesce(record.acked_at, func.now())},
        )
    )
    session.commit()
    return True


def _rowcount(result: Result[Any]) -> int:
    """Rows a DML statement changed; text() DML returns a CursorResult."""
    if not isinstance(result, CursorResult):
        raise UnsupportedObjectError("A DML statement did not return a CursorResult")
    return _rowcount(result)


_PRUNABLE = text(
    """
    SELECT r.job_id FROM management.job_media_records r
     WHERE r.created_at < now() - make_interval(secs => :max_age)
        OR (r.acked_at IS NOT NULL
            AND NOT EXISTS (SELECT 1 FROM management.execution_runs e WHERE e.run_id = r.job_id))
     ORDER BY r.created_at
     LIMIT :jobs
    """
)


def prune(session: Session, *, batch_size: int = 20_000, max_jobs: int = 100) -> int:
    """Delete rows no reader needs any more, committing per batch.

    That is rows of jobs acknowledged and gone, of any job started more than
    30 days ago, and budgets of jobs that no longer run. Returns rows deleted.
    """
    max_age = MAX_UNACKED_AGE.total_seconds()
    deleted = 0
    jobs: list[str] = list(
        session.execute(_PRUNABLE, {"max_age": max_age, "jobs": max_jobs}).scalars()
    )
    for job_id in jobs:
        for table in ("job_media_access", "job_media_attribution"):
            while True:
                result = session.execute(
                    text(
                        f"DELETE FROM management.{table} WHERE ctid IN ("
                        f" SELECT ctid FROM management.{table} WHERE job_id = :job LIMIT :limit)"
                    ),
                    {"job": job_id, "limit": batch_size},
                )
                session.commit()
                removed = _rowcount(result)
                deleted += removed
                if removed < batch_size:
                    break
        result = session.execute(
            text("DELETE FROM management.job_media_records WHERE job_id = :job"), {"job": job_id}
        )
        session.commit()
        deleted += _rowcount(result)
    result = session.execute(
        text(
            "DELETE FROM management.job_download_budgets b"
            " WHERE b.created_at < now() - make_interval(secs => :max_age)"
            " OR NOT EXISTS (SELECT 1 FROM management.execution_runs e WHERE e.run_id = b.job_id)"
        ),
        {"max_age": max_age},
    )
    session.commit()
    return deleted + _rowcount(result)


def run_prune_cycle() -> int:
    from ultima_scraper_db_archive.global_db import global_session

    with global_session() as session:
        return prune(session)
