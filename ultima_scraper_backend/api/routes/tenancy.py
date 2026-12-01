"""What a hosted front end's (UltimaScraperWeb's) jobs scraped and downloaded.

Jobs created with a ``download_byte_budget`` keep, per job, the media their
scrape returned and the media their download first put on disk (see
``database/job_media_access.py``). The front end pages them while the job runs
and acknowledges the job once it has everything; until then job deletion
leaves the rows alone (for 30 days at most). These routes sit behind the admin
token like every other route.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel
from ultima_scraper_db_archive.global_db import global_session

from ...database import job_media_access

router = APIRouter(prefix="/tenancy", tags=["tenancy"])
_session = global_session


class JobMediaItem(BaseModel):
    seq: int
    media_id: int
    performer_id: int | None
    performer_username: str | None
    content_type: str
    content_id: int
    media_type: str | None
    filename: str | None
    filepath: str | None
    size: int | None
    downloaded: bool
    caused_download: bool
    bytes_on_disk: int | None
    downloaded_at: datetime | None


class JobMediaPage(BaseModel):
    items: list[JobMediaItem]
    # Pass back as after_seq; equals after_seq when the page is empty.
    next_after_seq: int
    has_more: bool
    # The job's state (pending, running, paused, completed, failed,
    # cancelled), or "deleted" once the job itself is gone.
    job_status: str


class JobAcked(BaseModel):
    acked: bool


@router.get("/jobs/{job_id}/media", response_model=JobMediaPage)
def list_job_media(
    job_id: str,
    after_seq: int = Query(0, ge=0, description="seq of the last row already read"),
    limit: int = Query(500, ge=1, le=5000),
) -> dict[str, Any]:
    """The media this job's scrape returned, oldest change first.

    A row comes back with a higher ``seq`` when its media becomes downloaded
    (by this job or any other), so keep one cursor and upsert by
    (``media_id``, ``content_type``, ``content_id``). ``caused_download`` and
    ``bytes_on_disk`` are on every row of a media this job first put on disk:
    count them once per media.
    """
    with _session() as session:
        page = job_media_access.read_page(
            session, job_id=job_id, after_seq=after_seq, limit=limit
        )
    if page is None:
        raise HTTPException(status_code=404, detail=f"Job {job_id} not found")
    return page


@router.post("/jobs/{job_id}/ack", response_model=JobAcked)
def ack_job_media(job_id: str) -> dict[str, bool]:
    """The front end has this job's rows: normal job deletion may take them."""
    with _session() as session:
        if not job_media_access.ack(session, job_id):
            raise HTTPException(status_code=404, detail=f"Job {job_id} not found")
    return {"acked": True}
