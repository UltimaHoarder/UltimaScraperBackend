"""Download size estimates for order items, from what the archive already knows.

Nothing here asks a site. A subscription item is the performer's media: the
sizes the archive holds, plus the site's average size for each media item it
counts but has no size for. A PPV item is the media of its post or message,
estimated the same way.
"""

from __future__ import annotations

import logging
from collections import defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import Any, Literal

from sqlalchemy import case, func
from sqlalchemy import select as sa_select
from sqlmodel.sql.expression import Select as SQLModelSelect
from ultima_scraper_db_archive import ContentMediaAssoModel, MediaModel, UserInfoModel

from ..database.factory import MultiSiteDatabaseManager
from .statistics_service import DailyStatisticsSnapshot, StatisticsService

logger = logging.getLogger(__name__)

# known: the archive has a size for every media item.
# partial: some of the bytes are site averages, or some media has no size.
# unknown: the archive knows no sizes for this item.
SizeStatus = Literal["known", "partial", "unknown"]

_MESSAGE_TYPES = frozenset({"message", "mass_message"})


@dataclass(frozen=True, slots=True)
class SizeEstimate:
    estimated_size: int | None
    size_status: SizeStatus


UNKNOWN = SizeEstimate(None, "unknown")


@dataclass(frozen=True, slots=True)
class EstimateTarget:
    """What an order item would download: a performer, or one paid post."""

    user_id: int
    post_id: int | None = None
    content_type: str | None = None

    @property
    def is_message(self) -> bool:
        return (self.content_type or "").strip().lower() in _MESSAGE_TYPES


def target_for(item: Any) -> EstimateTarget:
    return EstimateTarget(
        user_id=int(item.user_id),
        post_id=int(item.post_id) if item.post_id is not None else None,
        content_type=item.content_type if item.post_id is not None else None,
    )


def combine(estimates: Iterable[SizeEstimate]) -> SizeEstimate:
    """The estimate for several items together. No items download nothing."""
    statuses: set[SizeStatus] = set()
    total = 0
    for estimate in estimates:
        statuses.add(estimate.size_status)
        total += estimate.estimated_size or 0
    if not statuses or statuses == {"known"}:
        return SizeEstimate(total, "known")
    if statuses == {"unknown"}:
        return UNKNOWN
    return SizeEstimate(total, "partial")


@dataclass(slots=True)
class _CategoryCounts:
    counts: dict[str, int]
    sized: dict[str, int]
    bytes: int = 0

    @classmethod
    def empty(cls) -> _CategoryCounts:
        return cls(defaultdict(int), defaultdict(int))


def _averages(snapshot: DailyStatisticsSnapshot | None) -> dict[str, int]:
    if snapshot is None:
        return {}
    overall = snapshot.avg_media_size_bytes
    pick = StatisticsService._pick_average
    return {
        "image": pick(snapshot.avg_image_size_bytes, overall),
        "video": pick(snapshot.avg_video_size_bytes, overall),
        "audio": pick(snapshot.avg_audio_size_bytes, overall),
        "other": pick(snapshot.avg_other_size_bytes, overall),
    }


def _result(known_bytes: int, guessed_bytes: int, missing: int) -> SizeEstimate:
    """missing: media counted but without a size."""
    if missing <= 0:
        return SizeEstimate(known_bytes, "known")
    total = known_bytes + guessed_bytes
    return SizeEstimate(total, "partial") if total > 0 else UNKNOWN


def _performer_estimate(
    info: Any | None,
    media: _CategoryCounts,
    averages: dict[str, int],
) -> SizeEstimate:
    known_count = sum(media.sized.values())
    media_count = int(info.media_count or 0) if info is not None else 0
    if info is None or media_count <= 0:
        # No count to check the archive against: what it holds is a lower bound.
        return SizeEstimate(media.bytes, "partial") if media.bytes > 0 else UNKNOWN
    missing = max(0, media_count - known_count)
    if missing == 0:
        return SizeEstimate(media.bytes, "known")
    remaining = {
        "image": max(0, int(info.image_count or 0) - media.sized["image"]),
        "video": max(
            0,
            int(info.video_count or 0)
            + int(info.stream_count or 0)
            - media.sized["video"],
        ),
        "audio": max(0, int(info.audio_count or 0) - media.sized["audio"]),
    }
    remaining["other"] = max(0, missing - sum(remaining.values()))
    guessed = sum(remaining[key] * averages.get(key, 0) for key in remaining)
    return _result(media.bytes, guessed, missing)


def _content_estimate(media: _CategoryCounts | None, averages: dict[str, int]) -> SizeEstimate:
    if media is None or not media.counts:
        return UNKNOWN
    guessed = 0
    missing = 0
    for category, count in media.counts.items():
        unsized = count - media.sized[category]
        missing += unsized
        guessed += unsized * averages.get(category, 0)
    return _result(media.bytes, guessed, missing)


def _category(value: Any) -> str:
    return StatisticsService._classify_category(value)


def _performer_media(session: Any, user_ids: list[int]) -> dict[int, _CategoryCounts]:
    rows = session.execute(
        sa_select(
            MediaModel.user_id,
            MediaModel.category,
            func.count(MediaModel.id),
            func.coalesce(func.sum(MediaModel.size), 0),
        )
        .where(MediaModel.user_id.in_(user_ids), MediaModel.size > 0)
        .group_by(MediaModel.user_id, MediaModel.category)
    ).all()
    media: dict[int, _CategoryCounts] = defaultdict(_CategoryCounts.empty)
    for user_id, category, count, size in rows:
        entry = media[int(user_id)]
        entry.sized[_category(category)] += int(count)
        entry.counts[_category(category)] += int(count)
        entry.bytes += int(size)
    return media


def _content_media(
    session: Any, column: Any, content_ids: list[int]
) -> dict[int, _CategoryCounts]:
    sized = case((MediaModel.size > 0, 1), else_=0)
    rows = session.execute(
        sa_select(
            column,
            MediaModel.category,
            func.count(MediaModel.id),
            func.sum(sized),
            func.coalesce(func.sum(case((MediaModel.size > 0, MediaModel.size), else_=0)), 0),
        )
        .join(MediaModel, MediaModel.id == ContentMediaAssoModel.media_id)
        .where(column.in_(content_ids))
        .group_by(column, MediaModel.category)
    ).all()
    media: dict[int, _CategoryCounts] = defaultdict(_CategoryCounts.empty)
    for content_id, category, count, sized_count, size in rows:
        entry = media[int(content_id)]
        entry.counts[_category(category)] += int(count)
        entry.sized[_category(category)] += int(sized_count or 0)
        entry.bytes += int(size)
    return media


def estimate_targets(
    site: str,
    targets: Sequence[EstimateTarget],
    snapshot: DailyStatisticsSnapshot | None,
) -> dict[EstimateTarget, SizeEstimate]:
    """Estimate each target from the site's archive. Blocking: run it in a thread."""
    unique = set(targets)
    if not unique:
        return {}
    averages = _averages(snapshot)
    performers = sorted({t.user_id for t in unique if t.post_id is None})
    posts = sorted({t.post_id for t in unique if t.post_id is not None and not t.is_message})
    messages = sorted({t.post_id for t in unique if t.post_id is not None and t.is_message})
    try:
        site_db = MultiSiteDatabaseManager().get_or_create_manager(site)
        with site_db.get_session() as session:
            infos: dict[int, Any] = {}
            performer_media: dict[int, _CategoryCounts] = {}
            if performers:
                infos = {
                    int(info.user_id): info
                    # Six columns: select() is typed for at most four.
                    for info in session.exec(
                        SQLModelSelect[Any](
                            UserInfoModel.user_id,
                            UserInfoModel.media_count,
                            UserInfoModel.image_count,
                            UserInfoModel.video_count,
                            UserInfoModel.audio_count,
                            UserInfoModel.stream_count,
                        ).where(UserInfoModel.user_id.in_(performers))
                    ).all()
                }
                performer_media = _performer_media(session, performers)
            post_media = (
                _content_media(session, ContentMediaAssoModel.post_id, posts) if posts else {}
            )
            message_media = (
                _content_media(session, ContentMediaAssoModel.message_id, messages)
                if messages
                else {}
            )
    except Exception:
        logger.warning("Could not estimate order sizes for %s", site, exc_info=True)
        return dict.fromkeys(unique, UNKNOWN)

    estimates: dict[EstimateTarget, SizeEstimate] = {}
    for target in unique:
        if target.post_id is None:
            estimates[target] = _performer_estimate(
                infos.get(target.user_id),
                performer_media.get(target.user_id, _CategoryCounts.empty()),
                averages,
            )
        else:
            source = message_media if target.is_message else post_media
            estimates[target] = _content_estimate(source.get(target.post_id), averages)
    return estimates


async def load_snapshot(site: str) -> DailyStatisticsSnapshot | None:
    """The site's latest daily statistics, without starting a build."""
    try:
        availability = await StatisticsService.get_statistics_availability(site)
    except Exception:
        logger.debug("No statistics snapshot for %s", site, exc_info=True)
        return None
    return availability.snapshot
