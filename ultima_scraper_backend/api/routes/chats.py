"""Chats API routes.

Provides endpoints for listing chats, messages, and sending messages.

Data Flow (DB-first with background sync):
1. Return cached data from the local database immediately.
2. Schedule a background task to sync fresh data from the API.
3. When background sync finishes, push a WebSocket event so the
   frontend knows to re-query.
4. Real-time updates arrive via WebSocket (webhook handler already
   saves them to the database).
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated, Any, Literal, cast

from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel
from sqlalchemy import and_, case, exists, literal_column, or_
from sqlalchemy import func as sa_func
from sqlalchemy.orm import selectinload
from sqlmodel import Session, select
from sqlmodel.sql.expression import Select as SQLModelSelect
from ultima_scraper_api import ContentType, user_types
from ultima_scraper_api.helpers import media_types
from ultima_scraper_db_archive import (
    ContentMediaAssoModel,
    DRMManifestModel,
    MediaModel,
    MessageModel,
    SubscriptionModel,
    UserAuthModel,
    UserInfoModel,
    UserModel,
    UserProfileMediaModel,
)

from ...content_persistence import policy_expiry, resolve_usapi_media_size
from ...database.helpers.user_sync import schedule_user_sync
from ...database.media_links import save_account_links, site_thumbnail_link
from ...helpers.background_tasks import spawn_background_task
from ...helpers.json_values import is_dict
from ...manager import BackendManager
from ...redis_events import JsonValue, publish_ws_event
from ..dependencies import get_backend_instance, get_backend_manager

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/chats", tags=["chats"])

# Track running background sync tasks to avoid duplicates
_active_chat_syncs: set[str] = set()
_active_message_syncs: set[str] = set()

# Cooldown: remember when each sync last completed to avoid re-syncing too often
_last_chat_sync: dict[str, float] = {}
_last_message_sync: dict[str, float] = {}
_SYNC_COOLDOWN_SECONDS = 60.0  # Minimum seconds between syncs for the same key

# Unread counts from the site's chat list, keyed by (site, auth user id, partner id).
# The archive has no read state, so these come from each background sync and
# are empty after a restart until the first one finishes.
_unread_counts: dict[tuple[str, int, int], int] = {}

ContentMediaAssociationRow = tuple[int, int | None, int | None, int | None]
PaidMessageRow = tuple[int, float | None, bool | None]
ChatSummaryRow = tuple[int, int, datetime | None, int | None, int]
ChatFilterState = Literal["include", "exclude"]


def _stringify_mapping(value: Mapping[Any, Any] | None) -> dict[str, object]:
    if not value:
        return {}
    return {str(key): item for key, item in value.items()}


def _schedule_user_sync(
    backend_manager: BackendManager,
    site: str,
    user: user_types,
) -> None:
    try:
        site_lower = site.lower()
        db_manager = None
        if (
            hasattr(backend_manager, "db_managers")
            and site_lower in backend_manager.db_managers
        ):
            db_manager = backend_manager.db_managers[site_lower]
        if not db_manager:
            logger.debug("No db_manager available for site %s", site_lower)
            return
        schedule_user_sync(user, site_lower, db_manager=db_manager)
    except Exception as exc:
        logger.debug("Failed to schedule user sync: %s", exc, exc_info=True)


class ChatUserInfo(BaseModel):
    """User info for chat list."""

    id: int
    username: str
    name: str | None = None
    avatar_url: str | None = None


class ChatInfo(BaseModel):
    """Chat preview info."""

    id: int  # User ID of the chat partner
    user: ChatUserInfo
    # Which of our accounts this conversation belongs to (its site user id).
    auth_user_id: int | None = None
    last_message_text: str | None = None
    last_message_at: str | None = None
    unread_count: int = 0
    has_purchased_feed: bool = False
    pinned_count: int = 0


class ChatListFilters(BaseModel):
    """Server-side filters for the chat list.

    ``downloaded``: the chat has message media and all of it is downloaded.
    ``subscribed``: the auth in the chat has an active subscription to the partner.
    ``min_price``/``max_price``: the partner's subscription price, a missing
    price counting as free (as the Users page does).
    """

    search: str | None = None
    unread_only: bool = False
    downloaded: ChatFilterState | None = None
    subscribed: ChatFilterState | None = None
    min_price: float | None = None
    max_price: float | None = None


class ChatPage(BaseModel):
    """One page of the chat list and how many chats match in all."""

    chats: list[ChatInfo] = []
    total: int = 0


class ChatListResponse(BaseModel):
    """Response for listing chats."""

    success: bool
    chats: list[ChatInfo] = []
    # Chats matching the filters across every page.
    total: int = 0
    has_more: bool = False
    next_offset: int | None = None
    source: Literal["db", "api"] = "db"
    syncing: bool = False
    error: str | None = None
    # Unread messages per auth user id, over every listed auth.
    unread_by_auth: dict[int, int] = {}


class MediaItemInfo(BaseModel):
    """Media item info (image, video, audio, gif)."""

    id: int
    media_type: str  # "photo", "video", "audio", "gif"
    url: str | None = None  # Direct URL (may be None for DRM-protected content)
    thumb_url: str | None = None  # Thumbnail URL
    preview_url: str | None = None  # Preview/smaller version URL
    local_url: str | None = (
        None  # Local file stream URL (fallback for DRM / expired CDN)
    )
    width: int | None = None
    height: int | None = None
    duration: int | None = None  # For videos/audio (seconds)
    can_view: bool = False  # Whether current user can view this media
    has_drm: bool = False  # Whether media is DRM-protected (requires special handling)
    is_ready: bool = False  # Whether media is processed and ready
    already_owned: bool = False  # Media exists in another paid/free message or post


class MessageInfo(BaseModel):
    """Single message info."""

    id: int
    text: str
    from_user_id: int
    from_username: str
    is_from_me: bool
    created_at: str
    is_tip: bool = False
    is_free: bool | None = None
    price: float | None = None
    media_count: int = 0
    media: list[MediaItemInfo] = []  # Media items attached to message
    is_opened: bool | None = None
    is_liked: bool = False
    has_rebundled_media: bool = False  # Some media already owned from another purchase


class MessageListResponse(BaseModel):
    """Response for listing messages."""

    success: bool
    messages: list[MessageInfo] = []
    has_more: bool = False
    next_offset_id: int | None = None
    source: Literal["db", "api"] = "db"
    syncing: bool = False
    error: str | None = None


class SendMessageRequest(BaseModel):
    """Request to send a message."""

    text: str
    price: float | None = None
    locked_text: bool | None = None


class SendMessageResponse(BaseModel):
    """Response after sending a message."""

    success: bool
    message: MessageInfo | None = None
    error: str | None = None


class BuyMessageResponse(BaseModel):
    """Response after purchasing a PPV message."""

    success: bool
    message: MessageInfo | None = None
    error: str | None = None
    # The job downloading the unlocked media, or why none was started.
    download_job_id: str | None = None
    download_error: str | None = None


class LikeMessageResponse(BaseModel):
    """Response after liking/unliking a message."""

    success: bool
    is_liked: bool = False
    error: str | None = None


def _save_message_to_db(
    engine: Any,
    msg: Any,
    auth_id: int,
    chat_user_id: int,
    site: str,
) -> None:
    """Save a message and its media to the database.

    Args:
        engine: Database engine
        msg: Message object from USAPI
        auth_id: The authenticated account ID
        chat_user_id: The chat partner's user ID
    """
    try:
        # Get author info - try multiple methods
        author = None
        author_id = 0

        # Method 1: get_author() method
        if hasattr(msg, "get_author") and callable(msg.get_author):
            author = msg.get_author()
            if author:
                author_id = getattr(author, "id", 0)

        # Method 2: fromUser attribute (common in OF API)
        if not author_id and hasattr(msg, "fromUser") and msg.fromUser:
            author = msg.fromUser
            author_id = getattr(author, "id", 0)

        # Method 3: user_id attribute directly on message
        if not author_id and hasattr(msg, "user_id") and msg.user_id:
            author_id = msg.user_id

        # If still no author_id, log warning but continue
        if not author_id:
            logger.warning(
                f"Could not determine author_id for message {getattr(msg, 'id', 'unknown')}. "
                f"Available attrs: {[a for a in dir(msg) if not a.startswith('_')][:20]}"
            )
            # Default to chat_user_id if not from auth
            author_id = chat_user_id

        is_from_me = author_id == auth_id

        # Determine receiver_id
        if is_from_me:
            receiver_id = chat_user_id
        else:
            receiver_id = auth_id

        # Parse created_at
        created_at = datetime.now(UTC)
        if hasattr(msg, "created_at") and msg.created_at:
            created_at = msg.created_at

        # Get price and media count
        price = float(getattr(msg, "price", 0) or 0)
        media_list = getattr(msg, "media", []) or []

        with Session(engine) as session:  # type: ignore[arg-type]
            # Check if message already exists
            existing = session.exec(
                select(MessageModel).where(MessageModel.id == msg.id)
            ).first()

            if not existing:
                # Create message record
                new_message = MessageModel(
                    id=msg.id,
                    user_id=author_id,
                    receiver_id=receiver_id,
                    text=getattr(msg, "text", "") or "",
                    price=price,
                    paid=getattr(msg, "paid", None),
                    liked=bool(getattr(msg, "isLiked", False)),
                    media_count=len(media_list),
                    created_at=created_at,
                )
                session.add(new_message)
            else:
                # Update mutable fields only after immutable identity matched.
                changed = False
                api_paid = getattr(msg, "paid", None)
                merged_paid = (
                    existing.paid
                    if existing.paid is True
                    else (api_paid if api_paid is not None else existing.paid)
                )
                if existing.paid != merged_paid:
                    existing.paid = merged_paid
                    changed = True
                api_liked = bool(getattr(msg, "isLiked", False))
                if hasattr(existing, "liked") and existing.liked != api_liked:
                    existing.liked = api_liked
                    changed = True
                api_text = getattr(msg, "text", "") or ""
                if api_text and existing.text != api_text:
                    existing.text = api_text
                    changed = True
                if changed:
                    session.add(existing)

            # Always process media (backfills duration/DRM on existing records)
            for media in media_list:
                _save_media_to_db(
                    session,
                    media,
                    msg.id,
                    author_id,
                    site=site,
                    authoritative_created_at=created_at,
                    auth_id=auth_id,
                )

            session.commit()
            logger.debug(
                f"Saved message {msg.id} to DB: from={author_id}, to={receiver_id}, "
                f"is_from_me={is_from_me}, media={len(media_list)}"
            )

    except Exception:
        logger.exception(
            f"Failed to save message {getattr(msg, 'id', 'unknown')} to DB",
        )


def _save_media_to_db(
    session: Session,
    media: Any,
    message_id: int,
    user_id: int,
    *,
    site: str,
    authoritative_created_at: datetime | None,
    auth_id: int,
) -> None:
    """Save a media item and its content association to the database.

    Args:
        session: Active database session
        media: Media object from USAPI
        message_id: Parent message ID
        user_id: User who owns the media
        auth_id: The account whose links the media carries
    """
    media_id = getattr(media, "id", None)
    if not media_id:
        return

    # Determine DRM status up-front (needed for both existing & new paths)
    has_drm = False
    if (
        hasattr(media, "files")
        and media.files
        and hasattr(media.files, "drm")
        and media.files.drm
    ):
        has_drm = True

    # Check if media exists
    existing = session.exec(select(MediaModel).where(MediaModel.id == media_id)).first()

    if existing:
        # Backfill mutable/site metadata after immutable identity matched.
        changed = False
        raw_duration = getattr(media, "duration", 0) or 0
        if raw_duration and existing.duration is None:
            existing.duration = int(raw_duration)
            changed = True
        media_size = resolve_usapi_media_size(media)
        if media_size is not None and int(existing.size or 0) <= 0:
            existing.size = media_size
            changed = True
        if has_drm and not existing.drm:
            existing.drm = True
            changed = True
        # Update URL if it was previously null (for example, after purchase).
        if not existing.url:
            new_url = None
            if hasattr(media, "files") and media.files:
                files = media.files
                if hasattr(files, "full") and files.full:
                    new_url = files.full.url
            elif hasattr(media, "source") and media.source:
                source = cast(object, media.source)
                if is_dict(source):
                    source_map = _stringify_mapping(
                        cast(Mapping[Any, Any], source)
                    )
                    raw_url = source_map.get("source") or source_map.get("url")
                    new_url = raw_url if isinstance(raw_url, str) else None
            if new_url:
                existing.url = new_url
                changed = True
        if changed:
            session.add(existing)
    else:
        # Get URL info
        url: str | None = None

        if hasattr(media, "files") and media.files:
            files = media.files
            if hasattr(files, "full") and files.full:
                url = files.full.url
        elif hasattr(media, "source") and media.source:
            source = cast(object, media.source)
            if is_dict(source):
                source_map = _stringify_mapping(cast(Mapping[Any, Any], source))
                raw_url = source_map.get("source") or source_map.get("url")
                url = raw_url if isinstance(raw_url, str) else None

        # Get created_at
        created_at = datetime.now(UTC)
        if hasattr(media, "created_at") and media.created_at:
            created_at = media.created_at

        # Normalize category: photo -> image, stream -> video, etc.
        raw_category = getattr(media, "type", "photo")
        normalized_category = (
            media_types.normalize(raw_category) if raw_category else "image"
        )

        # Extract duration (seconds) for video/audio
        raw_duration = getattr(media, "duration", 0) or 0
        duration: int | None = int(raw_duration) if raw_duration else None

        size = resolve_usapi_media_size(media)

        media_payload: dict[str, Any] = {
            "id": media_id,
            "user_id": user_id,
            "url": url,
            "duration": duration,
            "drm": has_drm,
            "category": normalized_category,
            "preview": False,
            "downloaded": False,
            "created_at": created_at,
        }
        if size is not None:
            media_payload["size"] = size

        new_media = MediaModel(**media_payload)
        session.add(new_media)

    # Persist DRM manifest data when available (USAPI MediaModel objects)
    if has_drm and hasattr(media, "files") and media.files and media.files.drm:
        drm = media.files.drm
        existing_manifest = session.exec(
            select(DRMManifestModel).where(DRMManifestModel.media_id == media_id)
        ).first()
        if not existing_manifest:
            manifest = DRMManifestModel(
                media_id=media_id,
                dash_manifest=drm.dash.manifest_url,
                dash_key_pair_id=drm.dash.key_pair_id,
                dash_policy=drm.dash.policy,
                dash_signature=drm.dash.signature,
                hls_manifest=drm.hls.manifest_url,
                hls_key_pair_id=drm.hls.key_pair_id,
                hls_policy=drm.hls.policy,
                hls_signature=drm.hls.signature,
            )
            session.add(manifest)
        else:
            existing_manifest.dash_manifest = drm.dash.manifest_url
            existing_manifest.dash_key_pair_id = drm.dash.key_pair_id
            existing_manifest.dash_policy = drm.dash.policy
            existing_manifest.dash_signature = drm.dash.signature
            existing_manifest.hls_manifest = drm.hls.manifest_url
            existing_manifest.hls_key_pair_id = drm.hls.key_pair_id
            existing_manifest.hls_policy = drm.hls.policy
            existing_manifest.hls_signature = drm.hls.signature
        session.flush()
        save_account_links(
            session,
            [
                {
                    "media_id": int(media_id),
                    "auth_id": auth_id,
                    "url": drm.dash.manifest_url,
                    "thumbnail_url": site_thumbnail_link(media),
                    "expires_at": policy_expiry(drm.dash.policy),
                }
            ],
        )

    # Create content-media association if not exists
    existing_asso = session.exec(
        select(ContentMediaAssoModel).where(
            ContentMediaAssoModel.message_id == message_id,
            ContentMediaAssoModel.media_id == media_id,
        )
    ).first()

    if not existing_asso:
        new_asso = ContentMediaAssoModel(
            message_id=message_id,
            media_id=media_id,
        )
        session.add(new_asso)


# ---------------------------------------------------------------------------
# DB-first query helpers
# ---------------------------------------------------------------------------


def _get_db_engine(backend_manager: BackendManager, site: str) -> object | None:
    """Return the SQLAlchemy engine for *site*, or ``None``."""
    site_lower = site.lower()
    if (
        hasattr(backend_manager, "db_managers")
        and site_lower in backend_manager.db_managers
    ):
        db_mgr = backend_manager.db_managers[site_lower]
        if hasattr(db_mgr, "engine") and db_mgr.engine:
            return db_mgr.engine
    return None


def _get_redis_manager(backend_manager: BackendManager) -> object | None:
    """Return the Redis manager (if available) for publishing WS events."""
    manager = getattr(backend_manager, "redis_manager", None)
    if manager is not None:
        return manager

    manager = getattr(backend_manager, "redis", None)
    if manager is not None:
        return manager

    manager = getattr(backend_manager, "_redis_manager", None)
    if manager is not None:
        return manager

    return None


async def _publish_sync_event(
    backend_manager: BackendManager,
    event: dict[str, JsonValue],
) -> None:
    """Publish a chat sync event to clients.

    Uses Redis pub/sub when available; falls back to direct local WebSocket
    broadcast so DB-first routes still notify connected clients in local mode.
    """
    redis = _get_redis_manager(backend_manager)
    if redis is not None:
        await publish_ws_event(redis, event)
        return

    try:
        from .websocket import broadcast_event

        broadcast = cast(Any, broadcast_event)
        await broadcast(event)
    except Exception as exc:
        logger.debug("Failed to broadcast sync event directly: %s", exc, exc_info=True)


def _chat_filter_conditions(
    summary: Any, filters: ChatListFilters, site: str, auth_ids: list[int]
) -> list[Any] | None:
    """WHERE conditions on the per-chat summary, or None when nothing can match."""
    partner = summary.c.partner_id
    own = summary.c.own_id
    conditions: list[Any] = []

    if filters.downloaded == "include":
        conditions.append(and_(summary.c.media_total > 0, summary.c.media_pending == 0))
    elif filters.downloaded == "exclude":
        conditions.append(or_(summary.c.media_total == 0, summary.c.media_pending > 0))

    if filters.subscribed is not None:
        active_subscription = exists().where(
            SubscriptionModel.user_id == partner,
            SubscriptionModel.subscriber_id == own,
            SubscriptionModel.active.is_(True),
        )
        conditions.append(
            active_subscription if filters.subscribed == "include" else ~active_subscription
        )

    if filters.min_price is not None or filters.max_price is not None:
        price = sa_func.coalesce(
            select(UserInfoModel.price)
            .where(UserInfoModel.user_id == partner)
            .limit(1)
            .scalar_subquery(),
            0,
        )
        if filters.min_price is not None:
            conditions.append(price >= filters.min_price)
        if filters.max_price is not None:
            conditions.append(price <= filters.max_price)

    term = (filters.search or "").strip().lower()
    if term:
        matches = [
            exists().where(
                UserModel.id == partner,
                sa_func.lower(UserModel.username).contains(term, autoescape=True),
            ),
            exists().where(
                UserInfoModel.user_id == partner,
                sa_func.lower(UserInfoModel.name).contains(term, autoescape=True),
            ),
        ]
        if term.isdigit():
            matches.append(partner == int(term))
        conditions.append(or_(*matches))

    if filters.unread_only:
        # Read state lives only in the last sync's cache, not the archive.
        site_key = site.lower()
        pairs = [
            and_(own == auth_user_id, partner == partner_id)
            for (count_site, auth_user_id, partner_id), count in _unread_counts.items()
            if count_site == site_key and auth_user_id in auth_ids and count > 0
        ]
        if not pairs:
            return None
        conditions.append(or_(*pairs))

    return conditions


def _get_chats_from_db(
    engine: Any,
    auth_ids: list[int],
    limit: int = 100,
    site: str = "",
    offset: int = 0,
    filters: ChatListFilters | None = None,
) -> ChatPage:
    """Build one page of the chat list from the local database.

    Returns one row per conversation between one of *auth_ids* and another
    user, so two of our accounts chatting with the same user give two rows,
    sorted by most recent message. Filters run in SQL, so paging with
    *offset* stays correct under them.
    """
    filters = filters or ChatListFilters()
    page = ChatPage()
    chats = page.chats
    try:
        with Session(engine) as session:  # type: ignore[arg-type]
            # The "other" user of each message: the receiver when one of our
            # auths sent it, otherwise the sender.
            partner_col = case(
                (MessageModel.user_id.in_(auth_ids), MessageModel.receiver_id),
                else_=MessageModel.user_id,
            ).label("partner_id")
            own_col = case(
                (MessageModel.user_id.in_(auth_ids), MessageModel.user_id),
                else_=MessageModel.receiver_id,
            ).label("own_id")

            # Media counts are joined in only for the downloaded filter, so
            # the plain list stays a scan of the messages alone.
            needs_media = filters.downloaded is not None
            if needs_media:
                media_total: Any = sa_func.count(MediaModel.id)
                media_pending: Any = sa_func.coalesce(
                    sa_func.sum(
                        case(
                            (MediaModel.id.is_(None), 0),
                            (MediaModel.downloaded.is_(True), 0),
                            else_=1,
                        )
                    ),
                    0,
                )
            else:
                media_total = media_pending = literal_column("0")

            # One summary row per (partner, own auth). select() is typed for
            # at most four columns, so more use the Select constructor.
            summary_stmt = SQLModelSelect[Any](
                partner_col,
                own_col,
                sa_func.max(MessageModel.created_at).label("last_msg_at"),
                sa_func.max(MessageModel.id).label("last_msg_id"),
                media_total.label("media_total"),
                media_pending.label("media_pending"),
            ).select_from(MessageModel)
            if needs_media:
                summary_stmt = summary_stmt.outerjoin(
                    ContentMediaAssoModel,
                    ContentMediaAssoModel.message_id == MessageModel.id,
                ).outerjoin(MediaModel, MediaModel.id == ContentMediaAssoModel.media_id)
            summary = (
                summary_stmt.where(
                    or_(
                        MessageModel.user_id.in_(auth_ids),
                        MessageModel.receiver_id.in_(auth_ids),
                    )
                )
                .group_by(literal_column("partner_id"), literal_column("own_id"))
                .subquery()
            )

            conditions = _chat_filter_conditions(summary, filters, site, auth_ids)
            if conditions is None:
                return page
            conditions.append(summary.c.partner_id.is_not(None))

            rows = session.exec(
                SQLModelSelect[ChatSummaryRow](
                    summary.c.partner_id,
                    summary.c.own_id,
                    summary.c.last_msg_at,
                    summary.c.last_msg_id,
                    sa_func.count().over().label("total"),
                )
                .where(*conditions)
                .order_by(
                    summary.c.last_msg_at.desc(),
                    summary.c.last_msg_id.desc(),
                    summary.c.own_id,
                )
                .offset(offset)
                .limit(limit)
            ).all()

            if not rows:
                if offset > 0:
                    # Past the end, the window count has no row to ride on.
                    page.total = int(
                        session.exec(
                            SQLModelSelect[tuple[int]](sa_func.count())
                            .select_from(summary)
                            .where(*conditions)
                        ).one()[0]
                    )
                return page
            page.total = int(rows[0][4])

            partner_ids = list({partner_id for partner_id, _, _, _, _ in rows if partner_id})

            # Batch-load user info
            users_map: dict[int, UserModel] = {}
            if partner_ids:
                user_rows = session.exec(
                    select(UserModel).where(UserModel.id.in_(partner_ids))
                ).all()
                users_map = {u.id: u for u in user_rows}

            # Batch-load user info (names)
            info_map: dict[int, UserInfoModel] = {}
            if partner_ids:
                info_rows = session.exec(
                    select(UserInfoModel).where(UserInfoModel.user_id.in_(partner_ids))
                ).all()
                info_map = {ui.user_id: ui for ui in info_rows}

            # Batch-load latest avatar URLs (single query instead of N)
            avatar_map: dict[int, str | None] = {}
            if partner_ids:
                # Use a lateral subquery to get the latest avatar per user
                latest_sq = (
                    select(
                        UserProfileMediaModel.user_id,
                        UserProfileMediaModel.avatar_url,
                        sa_func.row_number()
                        .over(
                            partition_by=UserProfileMediaModel.user_id,
                            order_by=UserProfileMediaModel.created_at.desc(),
                        )
                        .label("rn"),
                    )
                    .where(UserProfileMediaModel.user_id.in_(partner_ids))
                    .subquery()
                )
                avatar_rows = cast(
                    list[tuple[int, str | None]],
                    session.exec(
                        select(latest_sq.c.user_id, latest_sq.c.avatar_url).where(
                            latest_sq.c.rn == 1
                        )
                    ).all(),
                )
                for uid, avatar_url in avatar_rows:
                    avatar_map[uid] = avatar_url

            # Batch-load last message text
            id_to_msg: dict[int, MessageModel] = {}
            last_msg_ids = [last_msg_id for _, _, _, last_msg_id, _ in rows if last_msg_id]
            if last_msg_ids:
                msg_rows = session.exec(
                    select(MessageModel).where(MessageModel.id.in_(last_msg_ids))
                ).all()
                id_to_msg = {m.id: m for m in msg_rows}

            for pid, own_id, _, last_msg_id, _ in rows:
                if not pid:
                    continue
                user = users_map.get(pid)
                info = info_map.get(pid)
                username = (user.username if user else None) or f"user_{pid}"
                name = info.name if info else None
                avatar_url = avatar_map.get(pid)

                last_msg = id_to_msg.get(last_msg_id) if last_msg_id else None
                last_text = (last_msg.text or "")[:100] if last_msg else None
                last_at = (
                    last_msg.created_at.isoformat()
                    if last_msg and last_msg.created_at
                    else None
                )

                chats.append(
                    ChatInfo(
                        id=pid,
                        user=ChatUserInfo(
                            id=pid,
                            username=username,
                            name=name,
                            avatar_url=avatar_url,
                        ),
                        last_message_text=last_text,
                        last_message_at=last_at,
                        auth_user_id=own_id,
                        unread_count=_unread_counts.get((site.lower(), own_id, pid), 0),
                    )
                )

    except Exception:
        logger.exception("Failed to load chats from DB")

    return page


def _get_messages_from_db(
    engine: Any,
    auth_ids: list[int],
    chat_user_id: int,
    site_name: str,
    limit: int = 100,
    offset_id: int | None = None,
) -> tuple[list[MessageInfo], bool, int | None]:
    """Load messages for a conversation from the local database.

    Returns ``(messages, has_more, next_offset_id)`` where messages are in
    API order (newest first).

    Pagination is keyset-based using ``MessageModel.id`` (descending): callers
    pass ``offset_id`` and receive items with ``id < offset_id``.
    """
    messages: list[MessageInfo] = []
    has_more = False
    next_offset_id: int | None = None
    try:
        with Session(engine) as session:  # type: ignore[arg-type]
            # Messages where (user_id in auth_ids AND receiver_id == chat_user_id)
            # OR (user_id == chat_user_id AND receiver_id in auth_ids)
            stmt = (
                select(MessageModel)
                .where(
                    or_(
                        (
                            MessageModel.user_id.in_(auth_ids)
                            & (MessageModel.receiver_id == chat_user_id)
                        ),
                        (
                            (MessageModel.user_id == chat_user_id)
                            & MessageModel.receiver_id.in_(auth_ids)
                        ),
                    )
                )
                .options(
                    selectinload(
                        MessageModel.media  # type: ignore[arg-type]
                    ).selectinload(
                        MediaModel.filepaths  # type: ignore[arg-type]
                    ),
                )
            )

            if offset_id is not None:
                stmt = stmt.where(MessageModel.id < offset_id)

            stmt = stmt.order_by(MessageModel.id.desc()).limit(limit + 1)
            rows = cast(list[MessageModel], session.exec(stmt).all())

            if len(rows) > limit:
                has_more = True
                rows = rows[:limit]

            if has_more and rows:
                next_offset_id = rows[-1].id

            # Build username lookup for authors
            author_ids = {r.user_id for r in rows}
            user_rows = (
                cast(
                    list[UserModel],
                    session.exec(
                        select(UserModel).where(UserModel.id.in_(list(author_ids)))
                    ).all(),
                )
                if author_ids
                else []
            )
            username_map = {u.id: u.username or f"user_{u.id}" for u in user_rows}

            # ----- Rebundle detection: find media IDs owned elsewhere -----
            # Collect all media IDs from locked PPV messages so we can batch-query.
            locked_msg_media_ids: set[int] = set()
            locked_msg_ids: set[int] = set()
            for msg in rows:
                msg_is_locked = msg.price > 0 and not msg.paid
                if msg_is_locked and msg.media:
                    locked_msg_ids.add(msg.id)
                    for m in msg.media:
                        locked_msg_media_ids.add(m.id)

            # Query which of those media IDs also appear in OTHER content
            # (different messages that are paid/free, or posts/stories).
            already_owned_ids: set[int] = set()
            if locked_msg_media_ids:
                # Find content_media_asso rows for these media IDs that point
                # to a DIFFERENT message (already paid or free) or to a post/story.
                assoc_rows = cast(
                    list[ContentMediaAssociationRow],
                    session.exec(
                        select(
                            ContentMediaAssoModel.media_id,
                            ContentMediaAssoModel.message_id,
                            ContentMediaAssoModel.post_id,
                            ContentMediaAssoModel.story_id,
                        ).where(
                            ContentMediaAssoModel.media_id.in_(
                                list(locked_msg_media_ids)
                            )
                        )
                    ).all(),
                )

                # Build a lookup of message_id -> paid status for ownership check
                related_msg_ids = {
                    message_id
                    for _, message_id, _, _ in assoc_rows
                    if message_id and message_id not in locked_msg_ids
                }
                paid_msg_ids: set[int] = set()
                if related_msg_ids:
                    paid_rows = cast(
                        list[PaidMessageRow],
                        session.exec(
                            select(
                                MessageModel.id, MessageModel.price, MessageModel.paid
                            ).where(MessageModel.id.in_(list(related_msg_ids)))
                        ).all(),
                    )
                    for paid_message_id, price, paid in paid_rows:
                        is_free = price is None or price == 0
                        is_paid = bool(paid)
                        if is_free or is_paid:
                            paid_msg_ids.add(paid_message_id)

                for media_id, message_id, post_id, story_id in assoc_rows:
                    # Owned via a post or story (always accessible), or via a
                    # different message that is free or already paid
                    if post_id or story_id or (
                        message_id
                        and message_id not in locked_msg_ids
                        and message_id in paid_msg_ids
                    ):
                        already_owned_ids.add(media_id)

            # ----- Build response messages -----
            for msg in rows:
                is_from_me = msg.user_id in auth_ids

                # A message is locked when it has a price and hasn't been paid.
                msg_is_locked = msg.price > 0 and not msg.paid

                media_items: list[MediaItemInfo] = []
                has_rebundled = False
                for m in msg.media:
                    # Media is viewable only when not DRM-locked AND the
                    # parent message isn't behind an unpaid paywall.
                    can_view = not m.drm and not msg_is_locked
                    owned = m.id in already_owned_ids if msg_is_locked else False
                    if owned:
                        has_rebundled = True

                    # Check for a downloaded (non-preview) file on disk
                    filepaths = getattr(m, "filepaths", [])
                    has_local = any(
                        Path(fp.filepath).exists() for fp in filepaths if not fp.preview
                    )

                    # A protected video plays from the site too, unless it is
                    # still locked behind a price.
                    can_stream = has_local or (m.drm and not msg_is_locked)
                    local_url: str | None = None
                    if (m.drm or (can_view and not m.url)) and can_stream:
                        local_url = f"/api/v1/media/stream/{site_name}/{m.id}"

                    # A saved file and a protected video can have a thumbnail.
                    thumb_url: str | None = None
                    if can_stream:
                        thumb_url = f"/api/v1/media/thumbnail/{site_name}/{m.id}"

                    media_items.append(
                        MediaItemInfo(
                            id=m.id,
                            media_type=m.category or "photo",
                            url=m.url if can_view else None,
                            thumb_url=thumb_url,
                            preview_url=None,
                            local_url=local_url,
                            width=None,
                            height=None,
                            duration=getattr(m, "duration", None),
                            can_view=can_view or local_url is not None,
                            has_drm=m.drm,
                            is_ready=True,
                            already_owned=owned,
                        )
                    )

                messages.append(
                    MessageInfo(
                        id=msg.id,
                        text=msg.text or "",
                        from_user_id=msg.user_id,
                        from_username=username_map.get(
                            msg.user_id, f"user_{msg.user_id}"
                        ),
                        is_from_me=is_from_me,
                        created_at=msg.created_at.isoformat() if msg.created_at else "",
                        is_tip=False,
                        is_free=msg.price == 0,
                        price=msg.price,
                        media_count=len(media_items),
                        media=media_items,
                        is_opened=bool(msg.paid),
                        is_liked=bool(getattr(msg, "liked", False)),
                        has_rebundled_media=has_rebundled,
                    )
                )

    except Exception:
        logger.exception("Failed to load messages from DB")

    return messages, has_more, next_offset_id


def _unread_totals(site: str, auth_ids: list[int]) -> dict[int, int]:
    """Sum the cached unread counts per auth user id."""
    totals = dict.fromkeys(auth_ids, 0)
    site_key = site.lower()
    for (count_site, auth_user_id, _), count in _unread_counts.items():
        if count_site == site_key and auth_user_id in totals:
            totals[auth_user_id] += count
    return totals


def _remember_unread_counts(site: str, auth_user_id: int, chats: list[Any]) -> None:
    """Replace one auth's cached unread counts with the page just fetched."""
    site_key = site.lower()
    for key in [key for key in _unread_counts if key[0] == site_key and key[1] == auth_user_id]:
        del _unread_counts[key]
    for chat in chats:
        raw = cast(dict[str, Any], getattr(chat, "__raw__", None) or {})
        count = raw.get("unreadMessagesCount")
        user_id = getattr(getattr(chat, "user", None), "id", None)
        if isinstance(count, int) and count > 0 and isinstance(user_id, int):
            _unread_counts[(site_key, auth_user_id, user_id)] = count


def _get_auth_ids_for_site(engine: object, site: str, auth_id: int | None) -> list[int]:
    """Return auth user-IDs from the database for *site*.

    If *auth_id* is given, accepts either:
    - ``UserAuthModel.user_id`` (site account user id), or
    - ``UserAuthModel.id`` (auth record id)

    and always returns normalized site account user IDs.
    """
    try:
        with Session(engine) as session:  # type: ignore[arg-type]
            base_stmt = select(UserAuthModel).where(
                UserAuthModel.site == site.lower(),
                UserAuthModel.active.is_(True),
            )

            if auth_id is None:
                rows = session.exec(base_stmt).all()
                return list({int(row.user_id) for row in rows if row.user_id})

            # Resolve auth_id as either user_id or auth row id.
            resolved_row = session.exec(
                base_stmt.where(UserAuthModel.user_id == auth_id)
            ).first()

            if resolved_row is None:
                resolved_row = session.exec(
                    base_stmt.where(UserAuthModel.id == auth_id)
                ).first()

            if resolved_row and resolved_row.user_id:
                return [int(resolved_row.user_id)]

            return []
    except Exception as exc:
        logger.debug("Failed to query auth IDs from DB: %s", exc, exc_info=True)
        return [auth_id] if auth_id is not None else []


# ---------------------------------------------------------------------------
# Background sync tasks
# ---------------------------------------------------------------------------


def _sync_on_cooldown(sync_key: str, last_map: dict[str, float]) -> bool:
    """Return ``True`` if *sync_key* was synced recently (within cooldown)."""
    last = last_map.get(sync_key)
    return bool(last is not None and time.monotonic() - last < _SYNC_COOLDOWN_SECONDS)


async def _fetch_single_page_chats(
    auth: Any,
    limit: int = 50,
    offset: int = 0,
) -> list[Any]:
    """Fetch a *single page* of chats via the API (no recursion).

    This avoids the fully-recursive ``auth.get_chats()`` which walks
    every page and can take minutes for large accounts.
    """
    try:
        from ultima_scraper_api.apis.onlyfans.classes.chat_model import (
            ChatModel as APIChatModel,
        )
        from ultima_scraper_api.apis.onlyfans.urls import APIRoutes

        link = APIRoutes().list_chats(limit=limit, offset=offset)
        result = await auth.auth_session.json_request(link)  # type: ignore[union-attr]

        result_dict = cast(dict[str, Any], result) if is_dict(result) else None
        items = (
            cast(list[dict[str, Any]], result_dict.get("list", []))
            if result_dict
            else []
        )
        chats: list[Any] = []
        for item in items:
            try:
                chats.append(APIChatModel(item, auth))  # type: ignore[arg-type]
            except Exception:
                logger.debug("Ignoring a failure in _fetch_single_page_chats", exc_info=True)
                continue
        return chats
    except Exception as exc:
        logger.warning("Single-page chat fetch failed: %s", exc, exc_info=True)
        return []


async def _fetch_single_page_messages(
    user: Any,
    limit: int = 50,
) -> list[Any]:
    """Fetch a *single page* of messages via the API (no recursion).

    Avoids ``user.get_messages()`` which recursively walks all pages.
    """
    try:
        from ultima_scraper_api.apis.onlyfans.classes.message_model import (
            MessageModel as APIMessageModel,
        )
        from ultima_scraper_api.apis.onlyfans.urls import APIRoutes

        link = APIRoutes().list_messages(
            user.id,
            global_limit=limit,
            global_offset=None,  # type: ignore[union-attr]
        )
        result = await user.get_requester().json_request(link)  # type: ignore[union-attr]

        result_dict = cast(dict[str, Any], result) if is_dict(result) else None
        items = (
            cast(list[dict[str, Any]], result_dict.get("list", []))
            if result_dict
            else []
        )
        messages: list[Any] = []
        authed = user.get_authed()
        for item in items:
            try:
                from_user_data = cast(dict[str, Any] | None, item.get("fromUser"))
                if from_user_data:
                    from_user = authed.resolve_user(from_user_data)
                else:
                    from_user = user
                messages.append(APIMessageModel(item, from_user))
            except Exception:
                logger.debug("Ignoring a failure in _fetch_single_page_messages", exc_info=True)
                continue
        return messages
    except Exception as exc:
        logger.warning("Single-page message fetch failed: %s", exc, exc_info=True)
        return []


async def _background_sync_chats(
    backend_manager: BackendManager,
    site: str,
    auth_id: int | None,
    limit: int,
    offset: int,
) -> None:
    """Fetch the most recent page of chats from the API and save to DB.

    Only fetches a *single page* instead of recursively walking all
    chats — keeping this fast and truly background-friendly.
    Publishes a ``chats_synced`` WebSocket event when finished.
    """
    sync_key = f"chats:{site}:{auth_id}"
    if sync_key in _active_chat_syncs:
        return
    if _sync_on_cooldown(sync_key, _last_chat_sync):
        logger.debug("Chat sync on cooldown for %s — skipping", sync_key)
        return
    _active_chat_syncs.add(sync_key)

    try:
        # Yield immediately so the calling endpoint returns first
        await asyncio.sleep(0)

        logger.debug("Background chat sync started: site=%s auth_id=%s", site, auth_id)

        if auth_id is not None:
            auth = await asyncio.wait_for(
                backend_manager.get_authed_session(site, auth_id),
                timeout=30.0,
            )
            auths = [auth] if auth else []
        else:
            auths = await asyncio.wait_for(
                backend_manager.get_all_authed_sessions(site),
                timeout=30.0,
            )

        if not auths:
            return

        db_engine = _get_db_engine(backend_manager, site)
        # Cap the per-page limit to keep the request fast
        page_limit = min(limit, 50)

        for auth in auths:
            try:
                chats = await asyncio.wait_for(
                    _fetch_single_page_chats(auth, limit=page_limit, offset=offset),
                    timeout=30.0,
                )
                logger.info(
                    "Background sync: got %d chats for auth %s",
                    len(chats),
                    getattr(auth, "id", "?"),
                )
                auth_user_id = getattr(auth, "id", None)
                if isinstance(auth_user_id, int):
                    _remember_unread_counts(site, auth_user_id, chats)

                for chat in chats:
                    user = chat.user  # type: ignore[union-attr]
                    _schedule_user_sync(backend_manager, site, user)

                    if db_engine and chat.last_message:  # type: ignore[union-attr]
                        _save_message_to_db(
                            db_engine,
                            chat.last_message,
                            auth.id,
                            user.id,
                            site,
                        )  # type: ignore[union-attr]

                    # Yield to event loop between chat processing
                    await asyncio.sleep(0)

            except TimeoutError:
                logger.warning(
                    "Background chat sync timed out for auth %s",
                    getattr(auth, "id", "?"),
                )
            except Exception as exc:
                logger.warning(
                    "Background sync failed for auth %s: %s",
                    getattr(auth, "id", "?"),
                    exc,
                    exc_info=True,
                )

        # Notify frontend via WebSocket
        await _publish_sync_event(
            backend_manager,
            {
                "event": "chats_synced",
                "site": site,
                "auth_id": auth_id,
            },
        )

    except TimeoutError:
        logger.warning("Background chat sync timed out: %s", sync_key)
    except Exception:
        logger.exception("Background chat sync error")
    finally:
        _active_chat_syncs.discard(sync_key)
        _last_chat_sync[sync_key] = time.monotonic()


async def _background_sync_messages(
    backend_manager: BackendManager,
    site: str,
    auth_id: int,
    chat_user_id: int,
    limit: int,
) -> None:
    """Fetch the most recent page of messages from the API and save to DB.

    Only fetches a *single page* instead of all messages.
    Publishes a ``messages_synced`` WebSocket event when finished.
    """
    sync_key = f"messages:{site}:{auth_id}:{chat_user_id}"
    if sync_key in _active_message_syncs:
        return
    if _sync_on_cooldown(sync_key, _last_message_sync):
        logger.debug("Message sync on cooldown for %s — skipping", sync_key)
        return
    _active_message_syncs.add(sync_key)

    try:
        # Yield so the endpoint returns first
        await asyncio.sleep(0)

        logger.debug(
            "Background message sync started: site=%s auth=%s user=%s",
            site,
            auth_id,
            chat_user_id,
        )

        auth = await asyncio.wait_for(
            backend_manager.get_authed_session(site, auth_id),
            timeout=30.0,
        )
        if not auth:
            return

        user = None
        if hasattr(auth, "find_user"):
            user = auth.find_user(chat_user_id)
        if not user and hasattr(auth, "get_user"):
            user = await asyncio.wait_for(
                auth.get_user(str(chat_user_id)),
                timeout=15.0,
            )
        if not user:
            logger.warning("Background sync: user %s not found", chat_user_id)
            return

        _schedule_user_sync(backend_manager, site, user)

        # Fetch only one page of recent messages
        page_limit = min(limit, 50)
        messages = await asyncio.wait_for(
            _fetch_single_page_messages(user, limit=page_limit),
            timeout=30.0,
        )
        logger.info(
            "Background sync: got %d messages for user %s",
            len(messages),
            chat_user_id,
        )

        db_engine = _get_db_engine(backend_manager, site)
        if db_engine:
            for msg in messages:
                _save_message_to_db(db_engine, msg, auth_id, chat_user_id, site)

        # Notify frontend via WebSocket
        await _publish_sync_event(
            backend_manager,
            {
                "event": "messages_synced",
                "site": site,
                "auth_id": auth_id,
                "chat_user_id": chat_user_id,
            },
        )

    except TimeoutError:
        logger.warning("Background message sync timed out: %s", sync_key)
    except Exception:
        logger.exception("Background message sync error")
    finally:
        _active_message_syncs.discard(sync_key)
        _last_message_sync[sync_key] = time.monotonic()


@router.get("/sites")
def get_chat_sites() -> list[str]:
    """Get list of supported sites for chats."""
    return ["onlyfans"]


@router.get("/{site}", response_model=ChatListResponse)
async def list_chats(
    site: str,
    backend_manager: Annotated[BackendManager, Depends(get_backend_manager)],
    auth_id: int | None = Query(None, description="Filter by auth ID"),
    limit: int = Query(100, ge=1, le=500, description="Max results to return"),
    offset: int = Query(0, ge=0, description="Offset for pagination"),
    search: Annotated[
        str | None, Query(description="Partner username, name or id")
    ] = None,
    unread_only: Annotated[
        bool, Query(description="Only chats with unread messages")
    ] = False,
    downloaded: Annotated[
        ChatFilterState | None,
        Query(description="All of the chat's message media is downloaded"),
    ] = None,
    subscribed: Annotated[
        ChatFilterState | None,
        Query(description="The chat's auth is actively subscribed to the partner"),
    ] = None,
    min_price: Annotated[
        float | None, Query(ge=0, description="Partner's minimum price")
    ] = None,
    max_price: Annotated[
        float | None, Query(ge=0, description="Partner's maximum price")
    ] = None,
) -> ChatListResponse:
    """List one page of chats for a site/auth.

    Returns cached data from the local DB immediately and, for the first
    page, schedules a background API sync.  The frontend receives a
    ``chats_synced`` WebSocket event when the sync finishes and can re-query.
    """
    try:
        logger.debug("list_chats called: site=%s, auth_id=%s", site, auth_id)
        filters = ChatListFilters(
            search=search,
            unread_only=unread_only,
            downloaded=downloaded,
            subscribed=subscribed,
            min_price=min_price,
            max_price=max_price,
        )

        db_engine = _get_db_engine(backend_manager, site)
        if not db_engine:
            return ChatListResponse(
                success=False,
                error=f"No database available for {site}",
            )

        # Resolve auth user-IDs from the DB (auth_id may be user_id or auth row id)
        auth_ids = await asyncio.to_thread(
            _get_auth_ids_for_site, db_engine, site, auth_id
        )
        effective_auth_user_id = auth_ids[0] if auth_ids else None
        if not auth_ids:
            # No auth rows yet – still schedule a sync so the API can
            # populate the DB on first run.
            sync_key = f"chats:{site}:{effective_auth_user_id}"
            already_syncing = sync_key in _active_chat_syncs
            if not already_syncing and not _sync_on_cooldown(sync_key, _last_chat_sync):
                spawn_background_task(
                    _background_sync_chats(
                        backend_manager, site, effective_auth_user_id, limit, 0
                    )
                )
                already_syncing = True
            return ChatListResponse(
                success=True,
                chats=[],
                total=0,
                source="db",
                syncing=already_syncing,
            )

        # 1. Return DB data immediately
        page = await asyncio.to_thread(
            _get_chats_from_db,
            db_engine,
            auth_ids,
            limit=limit,
            site=site,
            offset=offset,
            filters=filters,
        )
        end = offset + len(page.chats)
        has_more = end < page.total

        # 2. Schedule background API sync (non-blocking). Later pages only
        # read the archive: the sync refreshes the site's newest chats.
        sync_key = f"chats:{site}:{effective_auth_user_id}"
        already_syncing = sync_key in _active_chat_syncs
        if (
            offset == 0
            and not already_syncing
            and not _sync_on_cooldown(sync_key, _last_chat_sync)
        ):
            spawn_background_task(
                _background_sync_chats(
                    backend_manager,
                    site,
                    effective_auth_user_id,
                    limit,
                    0,
                )
            )
            already_syncing = True

        return ChatListResponse(
            success=True,
            chats=page.chats,
            total=page.total,
            has_more=has_more,
            next_offset=end if has_more else None,
            source="db",
            syncing=already_syncing,
            unread_by_auth=_unread_totals(site, auth_ids),
        )

    except Exception as exc:
        logger.exception("Error listing chats")
        return ChatListResponse(success=False, error=str(exc))


@router.get("/{site}/{user_id}/messages", response_model=MessageListResponse)
async def list_messages(
    site: str,
    user_id: int,
    backend_manager: Annotated[BackendManager, Depends(get_backend_manager)],
    auth_id: int | None = Query(None, description="Auth ID to use"),
    limit: int = Query(50, ge=1, le=200, description="Max messages to return"),
    offset_id: int | None = Query(None, description="Message ID to start from"),
) -> MessageListResponse:
    """Get messages for a specific chat.

    Returns cached messages from the local DB immediately and schedules
    a background API sync.  A ``messages_synced`` WebSocket event is
    published when the sync completes.
    """
    try:
        db_engine = _get_db_engine(backend_manager, site)
        if not db_engine:
            return MessageListResponse(
                success=False, error=f"No database available for {site}"
            )

        # Resolve auth IDs (auth_id may be user_id or auth row id)
        auth_ids = await asyncio.to_thread(
            _get_auth_ids_for_site, db_engine, site, auth_id
        )
        effective_auth_id = auth_ids[0] if auth_ids else None

        # 1. Return DB data immediately
        messages_list, has_more, next_offset_id = await asyncio.to_thread(
            _get_messages_from_db,
            db_engine,
            auth_ids,
            user_id,
            site_name=site,
            limit=limit,
            offset_id=offset_id,
        )

        # 2. Schedule background API sync (only for the first page – no offset)
        syncing = False
        if effective_auth_id is not None and offset_id is None:
            sync_key = f"messages:{site}:{effective_auth_id}:{user_id}"
            syncing = sync_key in _active_message_syncs
            if not syncing and not _sync_on_cooldown(sync_key, _last_message_sync):
                spawn_background_task(
                    _background_sync_messages(
                        backend_manager,
                        site,
                        effective_auth_id,
                        user_id,
                        limit,
                    )
                )
                syncing = True

        return MessageListResponse(
            success=True,
            messages=messages_list,
            has_more=has_more,
            next_offset_id=next_offset_id,
            source="db",
            syncing=syncing,
        )

    except Exception as exc:
        logger.exception("Error listing messages")
        return MessageListResponse(success=False, error=str(exc))


@router.post("/{site}/{user_id}/messages", response_model=SendMessageResponse)
async def send_message(
    site: str,
    user_id: int,
    request: SendMessageRequest,
    backend_manager: Annotated[BackendManager, Depends(get_backend_manager)],
    auth_id: int | None = Query(None, description="Auth ID to use"),
) -> SendMessageResponse:
    """Send a message to a user."""
    try:
        # Get an authenticated session
        if auth_id is not None:
            auth = await backend_manager.get_authed_session(site, auth_id)
        else:
            auths = await backend_manager.get_all_authed_sessions(site)
            auth = auths[0] if auths else None

        if not auth:
            return SendMessageResponse(
                success=False, error="No authenticated account available"
            )

        # Send the message
        auth_obj = auth
        result = await auth_obj.send_message(
            to_user_id=user_id,
            text=request.text,
            price=request.price,
            lockedText=request.locked_text,
        )

        if is_dict(result):
            result_data = cast(dict[str, Any], result)
            error_message = result_data.get("message", "Unknown error")
        else:
            result_data = {}
            error_message = None

        if is_dict(result) and "error" in result_data:
            return SendMessageResponse(
                success=False,
                error=str(error_message),
            )

        # Parse result into MessageInfo
        msg_data = result_data
        created_at = datetime.now(UTC)
        if "createdAt" in msg_data:
            try:
                created_at = datetime.fromisoformat(str(msg_data["createdAt"]))
            except (ValueError, TypeError):
                pass

        message_info = MessageInfo(
            id=int(msg_data.get("id", 0) or 0),
            text=request.text,
            from_user_id=int(auth.id),
            from_username=auth.username or f"user_{int(auth.id)}",
            is_from_me=True,
            created_at=created_at.isoformat(),
            is_tip=False,
            is_free=request.price is None,
            price=request.price,
            media_count=0,
            is_opened=None,
        )

        # Save sent message to local DB so it appears immediately on re-query
        db_engine = _get_db_engine(backend_manager, site)
        if db_engine and message_info.id:
            try:
                with Session(db_engine) as session:  # type: ignore[arg-type]
                    existing = session.exec(
                        select(MessageModel).where(MessageModel.id == message_info.id)
                    ).first()
                    if not existing:
                        new_msg = MessageModel(
                            id=message_info.id,
                            user_id=int(auth.id),
                            receiver_id=user_id,
                            text=request.text or "",
                            price=request.price or 0.0,
                            paid=None,
                            media_count=0,
                            created_at=created_at,
                        )
                        session.add(new_msg)
                        session.commit()
            except Exception as db_exc:
                logger.debug("Failed to persist sent message to DB: %s", db_exc, exc_info=True)

        return SendMessageResponse(success=True, message=message_info)

    except Exception as exc:
        logger.exception("Error sending message")
        return SendMessageResponse(success=False, error=str(exc))


class PPVDownloadNotQueued(Exception):
    """A bought message's download job could not be created."""


# Content types to scrape after purchasing PPV messages
_PPV_CONTENT_TYPES: list[ContentType] = [
    ContentType.MESSAGES,
]

_PPV_SITE_NAME_MAP: dict[str, Literal["OnlyFans", "Fansly"]] = {
    "onlyfans": "OnlyFans",
    "fansly": "Fansly",
}


def _known_username(value: object) -> str | None:
    """A real username, not a worker-proxy attribute stand-in or a blank."""
    return value.strip() if isinstance(value, str) and value.strip() else None


def _resolve_ppv_username(
    user: object,
    user_id: int,
    message: object,
    db_engine: object | None,
) -> str | None:
    """The performer's username for the post-purchase download job.

    The user from the worker pool carries only its id, so the username comes
    from the archive (every chat partner shown is saved there) or the
    message's sender, before any attribute on the user itself.
    """
    if db_engine is not None:
        try:
            with Session(db_engine) as session:  # type: ignore[arg-type]
                stored = session.exec(
                    select(UserModel.username).where(UserModel.id == user_id)
                ).first()
            if found := _known_username(stored):
                return found
        except Exception:
            logger.debug("Looking up username for user %s failed", user_id, exc_info=True)
    sender = getattr(message, "fromUser", None) or getattr(message, "from_user", None)
    getter = getattr(sender, "get", None)
    if callable(getter):
        sender_id = getter("id")
        if sender_id is None or str(sender_id) == str(user_id):
            if found := _known_username(getter("username")):
                return found
    for name in ("username", "name"):
        if found := _known_username(getattr(user, name, None)):
            return found
    return None


async def _create_ppv_scrape_job(
    site: str,
    auth_id: int,
    user_id: int,
    username: str | None,
    backend_manager: BackendManager,
) -> str:
    """Create a Scrape+Download job for a purchased PPV message.

    Downloads Messages content from the creator so the newly-unlocked media
    is scraped and persisted locally. Returns the job id; raises
    PPVDownloadNotQueued with the reason when no job could be made.
    """
    from uuid import uuid4

    from ...job_system import (
        Job,
        JobManager,
        JobStatus,
        Task,
        TaskType,
        build_task,
    )
    from ...models.backend import BackendInstance

    if not username:
        raise PPVDownloadNotQueued(f"the username of user {user_id} is unknown")

    site_name = _PPV_SITE_NAME_MAP.get(site.lower())
    if not site_name:
        raise PPVDownloadNotQueued(f"downloads after a purchase are not supported on {site}")

    job_id = str(uuid4())
    job_name = f"S+D: {username} Messages (PPV Purchase)"

    tasks: list[Task] = []
    for ct in _PPV_CONTENT_TYPES:
        scrape_task = build_task(
            task_type=TaskType.SCRAPE,
            site_name=site_name,
            auth_id=auth_id,
            user_id=user_id,
            user_username=username,
            content_type=ct,
            download_media=True,
            save_to_db=True,
        )
        tasks.append(scrape_task)

        download_task = build_task(
            task_type=TaskType.DOWNLOAD,
            site_name=site_name,
            auth_id=auth_id,
            user_id=user_id,
            user_username=username,
            content_type=ct,
        )
        download_task.depends_on = [scrape_task.task_id]
        tasks.append(download_task)

    for task in tasks:
        task.job_id = job_id

    job = Job(
        job_id=job_id,
        name=job_name,
        tasks=tasks,
        state=JobStatus.PENDING,
        created_by="chats_ppv_buy",
    )

    redis_manager = getattr(
        backend_manager, "redis", getattr(backend_manager, "_redis_manager", None)
    )

    backend_instance: BackendInstance | None = None
    try:
        backend_instance = await get_backend_instance()
    except Exception:
        logger.debug("Ignoring a failure in _create_ppv_scrape_job", exc_info=True)

    if (
        backend_instance
        and backend_instance.distributed_mode
        and backend_instance.redis
        and backend_instance.redis.is_connected
    ):
        manager = JobManager(backend_instance.redis)
        job = await manager.prepare_job(job)
        await manager.activate_job(job, distributed_mode=True)
    elif redis_manager and getattr(redis_manager, "is_connected", False):
        manager = JobManager(redis_manager)
        job = await manager.prepare_job(
            job, backend_id=backend_instance.instance_id if backend_instance else None,
            select_backend=backend_instance is None,
        )
        await manager.activate_job(job, distributed_mode=False)
    elif backend_instance is not None:
        await backend_instance.active_queue.enqueue(cast(Any, job))
    else:
        raise PPVDownloadNotQueued("Redis is not connected and no backend is available")

    logger.info(
        "Created PPV S+D job %s for %s (user_id=%s) on %s",
        job_id,
        username,
        user_id,
        site,
    )
    return job.job_id


@router.post(
    "/{site}/{user_id}/messages/{message_id}/buy",
    response_model=BuyMessageResponse,
)
async def buy_message(
    site: str,
    user_id: int,
    message_id: int,
    backend_manager: Annotated[BackendManager, Depends(get_backend_manager)],
    auth_id: int | None = Query(None, description="Auth ID to use"),
) -> BuyMessageResponse:
    """Buy/unlock a PPV message.

    Note: Messages are per-conversation and must be purchased by the auth
    that is chatting with that user. Cannot use spender selection for messages.
    """
    try:
        if auth_id is not None:
            auth = await backend_manager.get_authed_session(site, auth_id)
        else:
            auths = await backend_manager.get_all_authed_sessions(site)
            auth = auths[0] if auths else None

        if not auth:
            return BuyMessageResponse(
                success=False, error="No authenticated account available"
            )

        user = None
        auth_obj = auth
        if hasattr(auth_obj, "find_user"):
            user = auth_obj.find_user(user_id)
        if not user and hasattr(auth_obj, "get_user"):
            user = await auth_obj.get_user(str(user_id))

        if not user:
            return BuyMessageResponse(success=False, error=f"User {user_id} not found")

        _schedule_user_sync(backend_manager, site, user)

        # ── Fetch the target message ──────────────────────────────────
        message = None

        # Strategy 1: fetch a small window around the message ID
        user_obj: Any = user
        if hasattr(user_obj, "get_messages"):
            try:
                msgs = cast(
                    list[Any],
                    await user_obj.get_messages(
                        limit=20,
                        offset_id=message_id + 1,
                    ),
                )
                message = next(
                    (m for m in msgs if getattr(m, "id", None) == message_id),
                    None,
                )
            except Exception as fetch_exc:
                logger.warning(
                    "get_messages(offset_id=%s) failed: %s",
                    message_id,
                    fetch_exc,
                    exc_info=True,
                )

        # Strategy 2: dedicated endpoint (may error on some API versions)
        if not message and hasattr(user_obj, "get_message_by_id"):
            try:
                message = await user_obj.get_message_by_id(
                    user_id=user_id,
                    message_id=message_id,
                    limit=10,
                    offset=0,
                )
                # get_message_by_id always returns a MessageModel, but it may
                # have been built from an empty dict if the message wasn't in
                # the response.  Treat id=0/None as "not found".
                if not getattr(message, "id", None):
                    message = None
            except Exception as fetch_exc:
                logger.warning(
                    "get_message_by_id(%s) failed: %s",
                    message_id,
                    fetch_exc,
                    exc_info=True,
                )

        if not message:
            return BuyMessageResponse(
                success=False, error=f"Message {message_id} not found"
            )

        # Validate the message is actually purchasable
        if hasattr(message, "canPurchase") and message.canPurchase is False:
            reason = getattr(
                message, "canPurchaseReason", "already purchased or not available"
            )
            return BuyMessageResponse(
                success=False,
                error=f"Message cannot be purchased: {reason}",
            )

        msg_price = getattr(message, "price", None)
        logger.info(
            "Buying message %s (price=%s, canPurchase=%s) for user %s",
            message_id,
            msg_price,
            getattr(message, "canPurchase", "N/A"),
            user_id,
        )

        message_obj = message
        if hasattr(message_obj, "buy_message") and callable(message_obj.buy_message):
            result = await cast(Any, message_obj.buy_message)()
        elif hasattr(message_obj, "buy_ppv") and callable(message_obj.buy_ppv):
            result = await cast(Any, message_obj.buy_ppv)()
        else:
            return BuyMessageResponse(
                success=False, error="Message does not support PPV purchase"
            )

        if is_dict(result) and "error" in result:
            result_map = _stringify_mapping(cast(Mapping[Any, Any], result))
            error_value = result_map.get("error")
            if is_dict(error_value):
                error_map = _stringify_mapping(cast(Mapping[Any, Any], error_value))
                code = str(error_map.get("code", "") or "")
                detail = str(error_map.get("message", "Purchase failed"))
                error_message = f"{detail} (code {code})" if code else detail
            else:
                error_message = str(error_value)
            logger.warning(
                "PPV purchase failed for message %s: %s", message_id, error_message
            )
            return BuyMessageResponse(success=False, error=error_message)

        # Mark message as paid in local DB so UI updates immediately
        db_engine = _get_db_engine(backend_manager, site)
        if db_engine:
            try:
                with Session(db_engine) as session:  # type: ignore[arg-type]
                    db_msg = session.exec(
                        select(MessageModel).where(MessageModel.id == message_id)
                    ).first()
                    if db_msg:
                        db_msg.paid = True
                        session.commit()
            except Exception as db_exc:
                logger.debug("Failed to update paid status in DB: %s", db_exc, exc_info=True)

        # Create a scrape+download job so the purchased media gets downloaded
        download_job_id: str | None = None
        download_error: str | None = None
        try:
            download_job_id = await _create_ppv_scrape_job(
                site=site,
                auth_id=int(auth.id),
                user_id=user_id,
                username=_resolve_ppv_username(user, user_id, message, db_engine),
                backend_manager=backend_manager,
            )
        except PPVDownloadNotQueued as reason:
            download_error = f"Bought, but the download was not queued: {reason}"
            logger.warning("PPV message %s %s", message_id, download_error)
        except Exception as job_exc:
            download_error = "Bought, but queueing the download failed"
            logger.warning(
                "Failed to create scrape+download job after PPV purchase: %s",
                job_exc,
                exc_info=True,
            )

        return BuyMessageResponse(
            success=True,
            message=None,
            download_job_id=download_job_id,
            download_error=download_error,
        )

    except Exception as exc:
        logger.exception("Error buying message")
        return BuyMessageResponse(success=False, error=str(exc))


@router.post(
    "/{site}/{user_id}/messages/{message_id}/like",
    response_model=LikeMessageResponse,
)
async def like_message(
    site: str,
    user_id: int,
    message_id: int,
    backend_manager: Annotated[BackendManager, Depends(get_backend_manager)],
    auth_id: int | None = Query(None, description="Auth ID to use"),
) -> LikeMessageResponse:
    """Toggle like/unlike on a message.

    Calls the OnlyFans API to toggle the like status, then updates the local DB.
    The API is bidirectional: if the message is liked it unlikes, and vice versa.
    """
    try:
        if auth_id is not None:
            auth = await backend_manager.get_authed_session(site, auth_id)
        else:
            auths = await backend_manager.get_all_authed_sessions(site)
            auth = auths[0] if auths else None

        if not auth:
            return LikeMessageResponse(
                success=False, error="No authenticated account available"
            )

        # Fetch the message object to call like_message() with proper signing
        user = None
        auth_obj = auth
        if hasattr(auth_obj, "find_user"):
            user = auth_obj.find_user(user_id)
        if not user and hasattr(auth_obj, "get_user"):
            user = await auth_obj.get_user(str(user_id))

        if not user:
            return LikeMessageResponse(success=False, error=f"User {user_id} not found")

        # Fetch the target message
        message = None
        user_obj: Any = user
        if hasattr(user_obj, "get_messages"):
            try:
                msgs = cast(
                    list[Any],
                    await user_obj.get_messages(limit=20, offset_id=message_id + 1),
                )
                message = next(
                    (m for m in msgs if getattr(m, "id", None) == message_id), None
                )
            except Exception as fetch_exc:
                logger.warning(
                    "get_messages(offset_id=%s) failed: %s", message_id, fetch_exc,
                    exc_info=True,
                )

        if not message and hasattr(user_obj, "get_message_by_id"):
            try:
                message = await user_obj.get_message_by_id(
                    user_id=user_id, message_id=message_id, limit=10, offset=0
                )
                if not getattr(message, "id", None):
                    message = None
            except Exception as fetch_exc:
                logger.warning(
                    "get_message_by_id(%s) failed: %s", message_id, fetch_exc,
                    exc_info=True,
                )

        if not message:
            return LikeMessageResponse(
                success=False, error=f"Message {message_id} not found"
            )

        # Call the like toggle via the USAPI model method
        message_obj: Any = message
        like_message = getattr(message_obj, "like_message", None)
        if callable(like_message):
            result = await cast(Any, like_message)()
        else:
            # Fallback: direct requester call
            requester = auth.get_requester()
            like_url = f"https://onlyfans.com/api2/v2/messages/{message_id}/like"
            # Check current liked state from DB to determine method
            currently_liked = False
            db_engine = _get_db_engine(backend_manager, site)
            if db_engine:
                try:
                    with Session(db_engine) as sess:  # type: ignore[arg-type]
                        db_msg_check = sess.exec(
                            select(MessageModel).where(MessageModel.id == message_id)
                        ).first()
                        if db_msg_check:
                            currently_liked = bool(db_msg_check.liked)
                except Exception:
                    logger.debug("Ignoring a failure in like_message", exc_info=True)
            method: str = "DELETE" if currently_liked else "POST"
            result = await requester.json_request(
                like_url, method=method, payload={"withUserId": user_id}
            )

        if is_dict(result) and "error" in result:
            result_map = _stringify_mapping(cast(Mapping[Any, Any], result))
            error_msg = result_map.get("error", {})
            if is_dict(error_msg):
                error_map = _stringify_mapping(cast(Mapping[Any, Any], error_msg))
                detail = str(error_map.get("message", "Like toggle failed"))
            else:
                detail = str(error_msg)
            return LikeMessageResponse(success=False, error=detail)

        # Toggle liked in local DB
        new_liked = True  # Default assumption
        db_engine = _get_db_engine(backend_manager, site)
        if db_engine:
            try:
                with Session(db_engine) as session:  # type: ignore[arg-type]
                    db_msg = session.exec(
                        select(MessageModel).where(MessageModel.id == message_id)
                    ).first()
                    if db_msg:
                        db_msg.liked = not db_msg.liked
                        new_liked = db_msg.liked
                        session.commit()
            except Exception as db_exc:
                logger.debug("Failed to update liked status in DB: %s", db_exc, exc_info=True)

        logger.info(
            "Toggled like on message %s (now liked=%s) for user %s",
            message_id,
            new_liked,
            user_id,
        )

        return LikeMessageResponse(success=True, is_liked=new_liked)

    except Exception as exc:
        logger.exception("Error toggling like on message")
        return LikeMessageResponse(success=False, error=str(exc))
