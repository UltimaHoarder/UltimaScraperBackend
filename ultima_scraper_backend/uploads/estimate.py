"""What a performer has downloaded, by content type, paid/free and media type.

Each downloaded media is counted once. A media in several contents (a post
and a message, say) takes one classification: paid wins over free, then
posts, archived posts, messages, mass messages, stories. Media in no content
(profile pictures and the like) are ``Other``. Paid means the content had a
price. Stories are always free.

Sizes are what the archive holds (``media.size``); 0 or missing counts as
unknown here and is read from disk when the upload is planned.
Blocking: call from a thread.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field
from sqlalchemy import select

CONTENT_TYPES: tuple[str, ...] = (
    "Posts",
    "ArchivedPosts",
    "Messages",
    "MassMessages",
    "Stories",
    "Other",
)
CONTENT_VALUES: tuple[str, ...] = ("Paid", "Free")
MEDIA_TYPES: tuple[str, ...] = ("images", "videos", "audios", "other")
_PRIORITY = {name: index for index, name in enumerate(CONTENT_TYPES)}
_CATEGORY = {"image": "images", "video": "videos", "audio": "audios", "gif": "videos"}


class ContentTypeFilter(BaseModel):
    """Per-content-type paid/free and media filter."""

    content_values: list[str] | None = Field(default=None, description="Paid, Free")
    media_types: list[str] | None = Field(default=None, description=f"Any of {', '.join(MEDIA_TYPES)}")


class UploadFilters(BaseModel):
    """Which of a performer's media go up. Empty or None selects everything."""

    content_types: list[str] | None = Field(default=None, description=f"Any of {', '.join(CONTENT_TYPES)}")
    content_values: list[str] | None = Field(default=None, description="Paid, Free")
    media_types: list[str] | None = Field(default=None, description=f"Any of {', '.join(MEDIA_TYPES)}")
    by_content_type: dict[str, ContentTypeFilter] | None = Field(
        default=None,
        description="Optional per-content-type paid/free and media selections",
    )

    def selects(self, row: MediaRow) -> bool:
        if self.by_content_type is not None:
            rule = self.by_content_type.get(row.content_type)
            if rule is None:
                return False
            return (
                (not rule.content_values or row.content_value in rule.content_values)
                and (not rule.media_types or row.media_type in rule.media_types)
            )
        return (
            (not self.content_types or row.content_type in self.content_types)
            and (not self.content_values or row.content_value in self.content_values)
            and (not self.media_types or row.media_type in self.media_types)
        )


@dataclass(slots=True)
class MediaRow:
    media_id: int
    content_type: str
    content_value: str
    media_type: str
    size: int
    created_at: datetime | None
    content_id: int | None = None


def media_type_for(category: Any) -> str:
    if isinstance(category, str):
        return _CATEGORY.get(category.strip().lower(), "other")
    return "other"


def _classify(
    story_id: int | None,
    post_id: int | None,
    post_price: float | None,
    post_archived: bool | None,
    message_id: int | None,
    message_price: float | None,
    mass_id: int | None,
    mass_price: float | None,
) -> tuple[str, str, int | None]:
    if post_id is not None:
        kind = "ArchivedPosts" if post_archived else "Posts"
        return kind, "Paid" if (post_price or 0) > 0 else "Free", post_id
    if message_id is not None:
        return "Messages", "Paid" if (message_price or 0) > 0 else "Free", message_id
    if mass_id is not None:
        return "MassMessages", "Paid" if (mass_price or 0) > 0 else "Free", mass_id
    if story_id is not None:
        return "Stories", "Free", story_id
    return "Other", "Free", None


def _better(candidate: tuple[str, str, int | None], current: tuple[str, str, int | None]) -> bool:
    if candidate[1] != current[1]:
        return candidate[1] == "Paid"
    return _PRIORITY[candidate[0]] < _PRIORITY[current[0]]


def site_session(site: str) -> Any:
    from ..database.factory import MultiSiteDatabaseManager

    return MultiSiteDatabaseManager().get_or_create_manager(site).get_session()


def performer_username(session: Any, user_id: int) -> str | None:
    from ultima_scraper_db_archive import UserModel

    return session.execute(select(UserModel.username).where(UserModel.id == user_id)).scalar_one_or_none()


def load_media(session: Any, user_id: int) -> list[MediaRow]:
    """Every downloaded media of the performer, classified once."""
    from ultima_scraper_db_archive import (
        ContentMediaAssoModel as Asso,
        MassMessageModel,
        MediaModel,
        MessageModel,
        PostModel,
    )

    rows = session.execute(
        select(
            MediaModel.id,
            MediaModel.category,
            MediaModel.size,
            MediaModel.created_at,
            Asso.story_id,
            Asso.post_id,
            PostModel.price,
            PostModel.archived,
            Asso.message_id,
            MessageModel.price,
            Asso.mass_message_id,
            MassMessageModel.price,
        )
        .select_from(MediaModel)
        .outerjoin(Asso, Asso.media_id == MediaModel.id)
        .outerjoin(PostModel, PostModel.id == Asso.post_id)
        .outerjoin(MessageModel, MessageModel.id == Asso.message_id)
        .outerjoin(MassMessageModel, MassMessageModel.id == Asso.mass_message_id)
        .where(MediaModel.user_id == user_id, MediaModel.downloaded.is_(True))
    ).all()
    chosen: dict[int, MediaRow] = {}
    keys: dict[int, tuple[str, str, int | None]] = {}
    for (
        media_id,
        category,
        size,
        created_at,
        story_id,
        post_id,
        post_price,
        post_archived,
        message_id,
        message_price,
        mass_id,
        mass_price,
    ) in rows:
        key = _classify(
            story_id, post_id, post_price, post_archived, message_id, message_price, mass_id, mass_price
        )
        current = keys.get(media_id)
        if current is not None and not _better(key, current):
            continue
        keys[media_id] = key
        chosen[media_id] = MediaRow(
            media_id=int(media_id),
            content_type=key[0],
            content_value=key[1],
            media_type=media_type_for(category),
            size=max(int(size or 0), 0),
            created_at=created_at,
            content_id=key[2],
        )
    return sorted(chosen.values(), key=sort_key)


def sort_key(row: MediaRow) -> tuple[int, str, float, int]:
    """Stable upload order: content type, then paid first, then oldest first."""
    stamp = row.created_at.timestamp() if row.created_at else 0.0
    paid_first = "0" if row.content_value == "Paid" else "1"
    return (_PRIORITY.get(row.content_type, 99), paid_first, stamp, row.media_id)


def breakdown(rows: Iterable[MediaRow]) -> list[dict[str, Any]]:
    groups: dict[tuple[str, str, str], dict[str, int]] = defaultdict(
        lambda: {"count": 0, "bytes": 0, "unknown_count": 0}
    )
    for row in rows:
        group = groups[(row.content_type, row.content_value, row.media_type)]
        group["count"] += 1
        group["bytes"] += row.size
        if row.size <= 0:
            group["unknown_count"] += 1
    return [
        {"content_type": ct, "content_value": cv, "media_type": mt, **values}
        for (ct, cv, mt), values in sorted(
            groups.items(),
            key=lambda item: (_PRIORITY.get(item[0][0], 99), item[0][1], item[0][2]),
        )
    ]


def summarize(rows: Sequence[MediaRow], filters: UploadFilters) -> dict[str, Any]:
    selected = [row for row in rows if filters.selects(row)]
    return {
        "breakdown": breakdown(rows),
        "total": {
            "count": len(rows),
            "bytes": sum(row.size for row in rows),
            "unknown_count": sum(1 for row in rows if row.size <= 0),
        },
        "selected": {
            "count": len(selected),
            "bytes": sum(row.size for row in selected),
            "unknown_count": sum(1 for row in selected if row.size <= 0),
        },
    }
