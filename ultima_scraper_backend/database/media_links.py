"""The links of protected videos, kept per account.

Links are signed for the account that fetched them. Only a protected video
can't be asked for again cheaply, so only its links are kept.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from sqlalchemy import text
from sqlmodel import Session

_SAVE = text(
    "INSERT INTO media_urls (media_id, auth_id, url, thumbnail_url, expires_at) "
    "SELECT :media_id, users.id, :url, :thumbnail_url, "
    "CAST(:expires_at AS timestamptz) FROM users WHERE users.id = :auth_id "
    "ON CONFLICT (media_id, auth_id) DO UPDATE SET url = excluded.url, "
    "thumbnail_url = COALESCE(excluded.thumbnail_url, media_urls.thumbnail_url), "
    "expires_at = excluded.expires_at, updated_at = now()"
)


def _read(value: object, name: str) -> object:
    return value.get(name) if isinstance(value, Mapping) else getattr(value, name, None)


def site_thumbnail_link(media: object) -> str | None:
    """The site's own picture of a media item."""

    files = _read(media, "files")
    # The preview is the whole frame; the thumb is a small square cut from it.
    for name in ("preview", "thumb"):
        link = _read(_read(files, name), "url")
        if isinstance(link, str) and link.strip():
            return link.strip()
    return None


def save_account_links(session: Session, links: Sequence[dict[str, Any]]) -> None:
    """Add or replace links; the media rows must be flushed already."""

    if links:
        session.execute(_SAVE, links).close()
