"""User search API routes.

Provides endpoints for searching/looking up users on supported sites.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import logging
import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Annotated, Any, Literal, cast

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query
from pydantic import BaseModel, Field
from sqlalchemy import Select, and_, case, exists, func, or_, text
from sqlalchemy import select as sa_select
from sqlalchemy.sql import visitors
from sqlalchemy.sql.elements import ColumnElement
from sqlalchemy.sql.selectable import FromClause
from sqlmodel import col, select
from sqlmodel.sql.expression import Select as SQLModelSelect
from ultima_scraper_api import get_enabled_sites, user_types
from ultima_scraper_db_archive import (
    HistoUserInfoModel,
    SocialModel,
    SubscriptionModel,
    UserAliasModel,
    UserAuthModel,
    UserInfoModel,
    UserModel,
    UserProfileMediaModel,
)
from ultima_scraper_db_archive.favourites_models import FavouriteModel

from ...database.factory import MultiSiteDatabaseManager
from ...database.helpers.user_sync import (
    record_user_alias,
    schedule_user_sync,
)
from ...database.threads import run_database_call
from ...helpers.errors import UnsupportedObjectError
from ...helpers.user_refresh import needs_user_refresh, normalize_utc
from ...models.backend import BackendInstance
from ...services.statistics_service import StatisticsService
from ...services.user_stats_cache import user_stats_cache
from ..dependencies import get_backend_instance, get_backend_manager

logger = logging.getLogger(__name__)

from ...services import favourites_service
from ...services.profile_refresh import queue_cached_profile_refresh
from ...sites import ENABLED_SITE_KEYS, site_title

router = APIRouter(prefix="/users", tags=["users"])


def _apply_identifier_filter(q: Any, search: str) -> Any:
    """Find matching IDs before sorting users, preserving alias deduplication."""
    trimmed_search = search.strip()
    if not trimmed_search:
        return q

    pattern = f"%{trimmed_search}%"
    matches = [
        sa_select(UserModel.id).where(UserModel.username.ilike(pattern)),
        sa_select(UserAliasModel.user_id).where(UserAliasModel.username.ilike(pattern)),
    ]
    if trimmed_search.isdigit():
        matches.append(sa_select(UserModel.id).where(UserModel.id == int(trimmed_search)))

    # OR with a correlated alias EXISTS can make LIMIT favor a backwards
    # primary-key scan of the entire users table. Independent UNION branches
    # let both username searches use their trigram indexes instead.
    return q.where(UserModel.id.in_(matches[0].union(*matches[1:])))


UserWithInfoRow = tuple[UserModel, UserInfoModel | None]


@dataclass(frozen=True)
class UserSortStage:
    """A part of the users list that one index returns already sorted."""

    order: Any
    where: ColumnElement[bool] | None = None
    # Ordered by a users column, so profiles can be looked up along the way.
    user_ordered: bool = False
    # The rows without a value, read in ID order.
    rest: bool = False
    # PostgreSQL underestimates how many users match price and count filters, and
    # then sorts them all. For these it is told to read the index in order.
    keep_index_order: bool = False


def user_sort_stages(
    sort_by: str,
    descending: bool,
    *,
    min_price: float | None = None,
    min_post_count: int | None = None,
) -> list[UserSortStage]:
    """Split a sort into parts that PostgreSQL can read straight from an index.

    Nearly every profile has no price and no posts, so only the others are
    indexed. An ORDER BY over all of them would sort hundreds of millions of
    rows; reading the indexed part and the rest one after the other doesn't.
    The NULLS placement has to match the index too.
    """
    by_id = col(UserModel.id).asc()
    if sort_by in ("price", "post_count"):
        value = col(UserInfoModel.price if sort_by == "price" else UserInfoModel.post_count)
        minimum = min_price if sort_by == "price" else min_post_count
        above_zero = UserSortStage(
            value.desc() if descending else value.asc(), value > 0, keep_index_order=True
        )
        if minimum is not None and minimum > 0:
            return [above_zero]
        rest = UserSortStage(
            by_id, or_(value <= 0, value.is_(None)), user_ordered=True, rest=True,
            keep_index_order=True,
        )
        return [above_zero, rest] if descending else [rest, above_zero]
    if sort_by == "last_checked_at":
        checked = col(UserModel.last_checked_at)
        # The same order as last_checked_at itself once the empty ones are out.
        indexed = func.coalesce(checked, UserModel.updated_at)
        return [
            UserSortStage(
                indexed.desc().nulls_last() if descending else indexed.asc().nulls_first(),
                checked.is_not(None),
                user_ordered=True,
                keep_index_order=True,
            ),
            UserSortStage(by_id, checked.is_(None), user_ordered=True, rest=True),
        ]
    if sort_by == "created_at":
        created = col(UserModel.created_at)
        order = created.desc().nulls_last() if descending else created.asc().nulls_first()
        return [UserSortStage(order, user_ordered=True, keep_index_order=True)]
    if sort_by == "id":
        by_column: Any = col(UserModel.id)
    else:
        # idx_users_username_lower serves this ordering.
        by_column = func.lower(UserModel.username)
    return [
        UserSortStage(
            by_column.desc() if descending else by_column.asc(), user_ordered=sort_by == "id"
        )
    ]


def read_staged_page[Stage, Row](
    stages: Sequence[Stage],
    offset: int,
    limit: int,
    fetch: Callable[[Stage, int, int], Sequence[Row]],
    count: Callable[[Stage, int], int],
) -> list[Row]:
    """Read one page of a list made of stages that follow each other.

    ``count`` returns a stage's rows, counting no further than its second argument.
    """
    rows: list[Row] = []
    for index, stage in enumerate(stages):
        found = fetch(stage, offset, limit - len(rows))
        rows.extend(found)
        if len(rows) >= limit or index == len(stages) - 1:
            break
        # The page starts in a later stage when this one ends before the offset.
        offset = 0 if found or not offset else offset - count(stage, offset)
    return rows


def user_page_ids(
    q: Select[Any], sort_expression: Any, offset: int, limit: int, *, profile_probe: bool = False
) -> Select[tuple[int]]:
    """Select one page's user IDs, so full profiles are only loaded for those."""
    narrow_query = q.with_only_columns(UserModel.id)
    if profile_probe:
        # For active performers ordered by an indexed user column (ID or creation
        # date), probe profiles in that index's order.
        # OFFSET 0 keeps PostgreSQL from flattening this correlated lookup into
        # a broad profile join followed by a sort before LIMIT.
        info_table = UserInfoModel.__table__
        probe = (sa_select(*info_table.c).where(UserInfoModel.user_id == UserModel.id)
                 .correlate(UserModel).offset(0).lateral("profile_probe"))
        replacements: dict[Any, Any] = {
            info_table: probe,
            **{column: probe.c[column.name] for column in info_table.c},
        }

        def replace(element: Any, **_kw: Any) -> Any:
            return replacements.get(element)

        def adapt_column[C: ColumnElement[Any]](expression: C) -> C:
            return visitors.replacement_traverse(expression, {}, replace)

        def adapt_from(source: FromClause) -> FromClause:
            adapted = visitors.replacement_traverse(source, {}, replace)
            if not isinstance(adapted, FromClause):
                raise UnsupportedObjectError("A FROM clause was replaced by a non-FROM element")
            return adapted

        narrow_query = sa_select(UserModel.id).select_from(
            *(adapt_from(source) for source in q.get_final_froms())
        )
        if q.whereclause is not None:
            narrow_query = narrow_query.where(adapt_column(q.whereclause))
        narrow_query = narrow_query.order_by(sort_expression)
    return narrow_query.offset(offset).limit(limit)


def load_user_rows(session: Any, user_ids: Sequence[int]) -> list[UserWithInfoRow]:
    """Load the users with their info, in the order of the IDs."""
    if not user_ids:
        return []
    # Outer join: a user may have no info row yet.
    rows = session.exec(
        select(UserModel, UserInfoModel)
        .outerjoin(UserInfoModel, UserModel.id == UserInfoModel.user_id)
        .where(col(UserModel.id).in_(user_ids))
    ).all()
    by_id = {user.id: (user, info) for user, info in rows}
    return [by_id[user_id] for user_id in user_ids if user_id in by_id]


SubscriptionWithAuthRow = tuple[SubscriptionModel, UserAuthModel]
UserStatsRow = tuple[int | None, int | None, int | None, float | None, int | None]

PROFILE_REFRESH_TIMEOUT_SECONDS = 45.0
PROFILE_LOOKUP_ROUTE_TIMEOUT_SECONDS = 10.0
PROFILE_LOOKUP_MAX_PROXY_ATTEMPTS = 3
# ID and saved-username lookups each try direct plus configured proxies.
# Every route can spend one timeout on login and another on get_user.
PROFILE_REFRESH_WORKER_TIMEOUT_SECONDS = (
    2 * (1 + PROFILE_LOOKUP_MAX_PROXY_ATTEMPTS)
    * 2 * PROFILE_LOOKUP_ROUTE_TIMEOUT_SECONDS
    + PROFILE_LOOKUP_ROUTE_TIMEOUT_SECONDS
)
PROFILE_REFRESH_QUEUE_WAIT_SECONDS = 60.0
PROFILE_REFRESH_WORKER_WAIT_SECONDS = (
    PROFILE_REFRESH_WORKER_TIMEOUT_SECONDS + PROFILE_REFRESH_QUEUE_WAIT_SECONDS
)
_profile_refresh_tasks: dict[tuple[str, int], asyncio.Task[bool]] = {}
_profile_refresh_errors: dict[tuple[str, int], str] = {}
_claimant_reconciliation_tasks: dict[tuple[str, int], asyncio.Task[None]] = {}


@dataclass(frozen=True)
class SavedUserRefreshState:
    id: int
    username: str | None
    last_checked_at: datetime | None


@dataclass(frozen=True)
class SiteUserLookupResult:
    """Outcome of checking a profile through the available network routes."""

    user: Any | None
    conclusive_missing: bool
    attempted_routes: int
    completed_routes: int


class UserSearchResult(BaseModel):
    """User search result."""

    id: int
    username: str
    name: str | None = None
    avatar_url: str | None = None
    header_url: str | None = None
    bio: str | None = None
    is_verified: bool = False
    is_subscribed: bool = False
    subscription_price: float | None = None
    posts_count: int | None = None
    photos_count: int | None = None
    videos_count: int | None = None
    site: str


class UserSearchResponse(BaseModel):
    """User search response."""

    success: bool
    user: UserSearchResult | None = None
    error: str | None = None


class MultiUserSearchResponse(BaseModel):
    """Multiple user search response."""

    results: list[UserSearchResult]
    errors: list[str] = []


class UserIdentifierCandidate(BaseModel):
    """One local account that claims a profile URL identifier."""

    user_id: int
    username: str
    active: bool
    last_checked_at: str | None = None
    matched_by: list[Literal["user_id", "username", "alias"]]


class UserIdentifierResolutionResponse(BaseModel):
    """Result of resolving a profile URL's ID, username, or historical alias."""

    success: bool
    status: Literal["resolved", "ambiguous", "not_found", "unavailable"]
    user_id: int | None = None
    username: str | None = None
    candidates: list[UserIdentifierCandidate] = []
    total: int = 0
    page: int = 1
    page_size: int = 20
    error: str | None = None


# Supported sites for user search
SUPPORTED_SITES = [site_name.lower() for site_name in get_enabled_sites()]
DESCRIPTION_TERM_PATTERN = re.compile(r'"([^"]+)"|(\S+)')


async def get_value(obj: Any, *attrs: str, default: Any = None) -> Any:
    """Helper to get value (handles sync/async methods and properties)"""
    for attr in attrs:
        if hasattr(obj, attr):
            val = getattr(obj, attr)
            if inspect.iscoroutinefunction(val):
                val = await val()
            elif callable(val):
                val = val()
            elif inspect.iscoroutine(val):
                val = await val
            if val is not None:
                return val
    return default


def _normalize_utc(dt: datetime | None) -> datetime | None:
    """Normalize database timestamps to timezone-aware UTC."""
    return normalize_utc(dt)


def _get_site_display_name(site: str) -> str:
    """Return the human-readable site name used by the auth bootstrap flow."""

    return site_title(site.strip().lower())


def extract_description_terms(value: str | None) -> list[str]:
    """Split a search string into terms, preserving quoted phrases."""

    if not value:
        return []

    terms: list[str] = []
    for match in DESCRIPTION_TERM_PATTERN.finditer(value):
        term = (match.group(1) or match.group(2) or "").strip()
        if term:
            terms.append(term)
    return terms


def _find_exact_existing_user(session: Any, identifier: str) -> UserModel | None:
    """Find an exact local user match for a username or numeric identifier."""

    normalized_identifier = identifier.strip().lstrip("@")
    if not normalized_identifier:
        return None

    if normalized_identifier.isdigit():
        return session.get(UserModel, int(normalized_identifier))

    return session.exec(
        select(UserModel).where(
            func.lower(UserModel.username) == normalized_identifier.lower()
        )
    ).first()


def _set_existing_user_status(
    site_db: Any,
    user_id: int,
    site: str,
    *,
    is_active: bool,
    username: str | None = None,
    avatar_url: str | None = None,
    header_url: str | None = None,
) -> bool:
    """Persist a minimal upstream-confirmed status update for an existing user."""

    with site_db.get_session() as session:
        existing_user = session.get(UserModel, user_id)
        if existing_user is None:
            return False

        existing_user.active = is_active
        normalized_username = username.strip().lstrip("@") if username else ""
        if normalized_username:
            record_user_alias(
                session,
                user_id,
                existing_user.username,
                canonical_username=normalized_username,
            )
            existing_user.username = normalized_username
        existing_user.last_checked_at = datetime.now(UTC)
        existing_user.touch()
        if avatar_url or header_url:
            latest_media = session.exec(
                select(UserProfileMediaModel)
                .where(UserProfileMediaModel.user_id == user_id)
                .order_by(UserProfileMediaModel.created_at.desc())
                .limit(1)
            ).first()
            should_insert = (
                latest_media is None
                or latest_media.avatar_url != avatar_url
                or latest_media.header_url != header_url
            )
            if should_insert:
                session.add(
                    UserProfileMediaModel(
                        user_id=user_id,
                        avatar_url=avatar_url,
                        header_url=header_url,
                    )
                )
        session.add(existing_user)
        session.commit()
        logger.info(
            "Updated local user %s on %s after upstream profile lookup (active=%s)",
            user_id,
            site,
            is_active,
        )
        return True


def _mark_existing_user_inactive(site_db: Any, user_id: int, site: str) -> bool:
    """Mark a local user inactive after the upstream API confirms it no longer exists."""

    return _set_existing_user_status(site_db, user_id, site, is_active=False)


async def _apply_minimal_user_refresh(
    site_db: Any, api_user: Any, user_id: int, site: str
) -> bool:
    """Fallback when a full sync fails but the upstream lookup succeeded."""

    upstream_is_active = bool(
        await get_value(api_user, "is_active", "active", default=True)
    )
    upstream_username = await get_value(api_user, "username", default=None)
    upstream_avatar = await get_value(
        api_user, "avatar", "avatarUrl", "avatar_url", default=None
    )
    upstream_header = await get_value(
        api_user, "header", "headerUrl", "banner", default=None
    )
    username = str(upstream_username) if upstream_username is not None else None
    avatar_url = str(upstream_avatar) if upstream_avatar is not None else None
    header_url = str(upstream_header) if upstream_header is not None else None
    return await run_database_call(
        _set_existing_user_status,
        site_db,
        user_id,
        site,
        is_active=upstream_is_active,
        username=username,
        avatar_url=avatar_url,
        header_url=header_url,
    )


async def _refresh_stale_existing_user(
    identifier: str, site: str, site_db: Any, *, use_worker_pool: bool = True,
    lookup_results: dict[str, Any] | None = None,
) -> bool:
    """Refresh a locally known user from the site API when its cache is stale."""

    def read_refresh_state() -> SavedUserRefreshState | None:
        with site_db.get_session() as session:
            user = _find_exact_existing_user(session, identifier)
            if user is None:
                return None
            return SavedUserRefreshState(user.id, user.username, user.last_checked_at)

    existing_user = await run_database_call(read_refresh_state)
    if existing_user is None:
        return False

    if not needs_user_refresh(existing_user.last_checked_at):
        return False

    site_lower = site.strip().lower()
    logger.info(
        "Refreshing stale user %s on %s; last_checked_at=%s",
        existing_user.id,
        site_lower,
        existing_user.last_checked_at,
    )

    async def lookup(value: str | int) -> SiteUserLookupResult:
        if lookup_results is None:
            return await lookup_site_user(site_lower, value, use_worker_pool=use_worker_pool)
        from types import SimpleNamespace

        from ...manager import wrap_worker_api_data

        result = lookup_results[str(value)]
        data = result.get("user")
        user = None
        if data is not None:
            user = SimpleNamespace(**wrap_worker_api_data(data))
            user.get_socials = lambda: result.get("socials", [])
        return SiteUserLookupResult(
            user=user,
            conclusive_missing=result["conclusive_missing"],
            attempted_routes=result["attempted_routes"],
            completed_routes=result["completed_routes"],
        )

    id_lookup = await lookup(existing_user.id)
    api_user = id_lookup.user

    if not api_user:
        saved_username = str(existing_user.username or "").strip().lstrip("@")
        username_lookup: SiteUserLookupResult | None = None
        if saved_username and saved_username.casefold() != f"u{existing_user.id}":
            logger.info(
                "Numeric ID %s did not resolve on %s; trying saved username %s",
                existing_user.id,
                site_lower,
                saved_username,
            )
            username_lookup = await lookup(saved_username)
            api_user = username_lookup.user

        if api_user is not None:
            resolved_user_id = int(getattr(api_user, "id", 0) or 0)
            if resolved_user_id > 0 and resolved_user_id != existing_user.id:
                synced = await _schedule_user_sync(
                    api_user,
                    site_lower,
                    observed_aliases=(saved_username,),
                    wait=True,
                )
                if not synced:
                    logger.warning(
                        "Saved username %s resolved from stale ID %s to replacement ID %s "
                        "on %s, but the replacement could not be persisted",
                        saved_username,
                        existing_user.id,
                        resolved_user_id,
                        site_lower,
                    )
                    return False

                await run_database_call(
                    _retire_missing_profile_claimant, site_db, existing_user.id
                )
                logger.info(
                    "Replaced stale user ID %s with %s for username %s on %s",
                    existing_user.id,
                    resolved_user_id,
                    saved_username,
                    site_lower,
                )
                return True

        if api_user is None and (
            not id_lookup.conclusive_missing
            or (username_lookup is not None and not username_lookup.conclusive_missing)
        ):
            attempted_routes = id_lookup.attempted_routes + (
                username_lookup.attempted_routes if username_lookup else 0
            )
            logger.warning(
                "Unable to confirm whether stale user %s or saved username %s exists "
                "on %s after %s network route attempt(s); preserving the saved profile",
                existing_user.id,
                saved_username or "<empty>",
                site_lower,
                attempted_routes,
            )
            return False

        if api_user is None:
            completed_routes = id_lookup.completed_routes + (
                username_lookup.completed_routes if username_lookup else 0
            )
            logger.warning(
                "All %s network route lookup(s) returned no profile for stale user %s "
                "or saved username %s on %s",
                completed_routes,
                existing_user.id,
                saved_username or "<empty>",
                site_lower,
            )
            await run_database_call(
                _mark_existing_user_inactive, site_db, existing_user.id, site_lower
            )
            return False

    sync_succeeded = await _sync_site_resolved_profile_user(
        site_lower,
        api_user,
        observed_aliases=(str(existing_user.username or ""),),
        use_worker_pool=use_worker_pool,
    )
    if not sync_succeeded:
        logger.warning(
            "Full sync failed while refreshing stale user %s on %s; applying minimal status update",
            existing_user.id,
            site_lower,
        )
        return await _apply_minimal_user_refresh(
            site_db, api_user, existing_user.id, site_lower
        )
    return True


def _profile_refresh_in_progress(site: str, user_id: int) -> bool:
    task = _profile_refresh_tasks.get((site.strip().lower(), user_id))
    return task is not None and not task.done()


async def _publish_profile_updated(site: str, user_id: int) -> None:
    # A hint follows committed persistence; clients re-read authoritative state.
    try:
        from ...redis_events import publish_ws_event
        instance = await get_backend_instance()
        await publish_ws_event(getattr(instance, "redis", None),
                               {"type": "user_profile_updated", "site": site, "user_id": user_id})
    except Exception:
        logger.warning("Could not publish profile hint for %s/%s", site, user_id, exc_info=True)


async def _run_profile_refresh(
    site: str,
    user_id: int,
    site_db: Any,
    *, force: bool = False,
) -> bool:
    """Run a profile refresh with a bounded wait for an upstream API response."""

    key = (site, user_id)
    try:
        manager = get_backend_manager()
        if manager is not None:
            def read_username() -> tuple[str, datetime | None] | None:
                with site_db.get_session() as session:
                    user = _find_exact_existing_user(session, str(user_id))
                    if user is None:
                        return None
                    return str(user.username or ""), getattr(user, "last_checked_at", None)

            saved = await run_database_call(read_username)
            if saved is None:
                return False
            username, checked_at = saved
            if not force and not needs_user_refresh(checked_at):
                return True
            from uuid import uuid4
            saved_at = normalize_utc(checked_at) if checked_at else None
            version = saved_at.isoformat() if saved_at else "missing"
            attempt = uuid4().hex if force else version
            from ...job_system.api_command_policy import expired_worker_result

            identity = f"profile:{site}:{user_id}:{attempt}"

            async def wait_for_profile(job_identity: str):
                while True:
                    result = await manager.submit_worker_api_command(
                        site,
                        "refresh_profile",
                        {"user_id": user_id, "username": username},
                        None,
                        guest=True,
                        timeout_seconds=PROFILE_REFRESH_WORKER_WAIT_SECONDS,
                        idempotency_key=job_identity,
                    )
                    if not (result.payload or {}).get("pending"):
                        return result
                    # A wait timeout is not a terminal job failure. Keep observing
                    # this same SQL job through queue delays and worker recovery.

            result = await wait_for_profile(identity)
            if not force and expired_worker_result(result):
                # Previously admitted single-attempt jobs are immutable. Join one
                # replacement per saved profile version across API processes;
                # its normal three-attempt budget bounds recovery work.
                result = await wait_for_profile(f"{identity}:lease-recovery-v1")
            if not result.success:
                _profile_refresh_errors[key] = result.message
                return False
            refreshed = await _refresh_stale_existing_user(
                str(user_id), site, site_db,
                lookup_results=(result.payload or {})["lookups"],
            )
            await _publish_profile_updated(site, user_id)
            return refreshed
        refreshed = await asyncio.wait_for(
            _refresh_stale_existing_user(str(user_id), site, site_db),
            timeout=PROFILE_REFRESH_TIMEOUT_SECONDS,
        )
        await _publish_profile_updated(site, user_id)
        return refreshed
    except TimeoutError:
        message = (
            "The upstream profile refresh timed out after "
            f"{PROFILE_REFRESH_TIMEOUT_SECONDS:.0f} seconds."
        )
        _profile_refresh_errors[key] = message
        logger.warning("Profile refresh timed out for %s/%s", site, user_id)
        return False


def ensure_profile_refresh_started(
    site: str,
    user_id: int,
    site_db: Any,
    *,
    force: bool = False,
) -> bool:
    """Start one background refresh per profile and return whether it is running."""

    site_key = site.strip().lower()
    key = (site_key, user_id)
    existing = _profile_refresh_tasks.get(key)
    if existing is not None and not existing.done():
        return True

    # Failed automatic attempts stay visible to the operator instead of silently
    # cycling forever every time the profile page polls.  A forced refresh clears
    # the error and starts a genuinely new attempt.
    if not force and key in _profile_refresh_errors:
        return False

    _profile_refresh_errors.pop(key, None)
    task = asyncio.create_task(
        (_run_profile_refresh(site_key, user_id, site_db, force=True) if force else
         _run_profile_refresh(site_key, user_id, site_db)),
        name=f"profile-refresh:{site_key}:{user_id}",
    )
    _profile_refresh_tasks[key] = task

    def _finish(completed: asyncio.Task[bool]) -> None:
        is_current = _profile_refresh_tasks.get(key) is completed
        if is_current:
            _profile_refresh_tasks.pop(key, None)
        try:
            refreshed = completed.result()
        except asyncio.CancelledError:
            logger.debug("Profile refresh cancelled for %s/%s", site_key, user_id)
        except Exception:
            logger.exception("Background profile refresh failed for %s/%s", site_key, user_id)
        else:
            if is_current:
                if refreshed:
                    _profile_refresh_errors.pop(key, None)
                else:
                    _profile_refresh_errors.setdefault(
                        key,
                        "The latest upstream profile refresh could not be completed.",
                    )
            logger.info(
                "Background profile refresh finished for %s/%s (updated=%s)",
                site_key,
                user_id,
                refreshed,
            )

    task.add_done_callback(_finish)
    return True


def _is_subscription_expired(expires_at: datetime | None) -> bool:
    """Check whether a subscription expiry is in the past."""

    normalized = _normalize_utc(expires_at)
    if normalized is None:
        return False
    return normalized <= datetime.now(UTC)


def _select_profile_subscription(
    subscriptions: Sequence[SubscriptionWithAuthRow],
) -> SubscriptionWithAuthRow | None:
    """Choose the canonical subscription row to display on the profile page."""

    best_row: tuple[SubscriptionModel, UserAuthModel] | None = None
    for candidate_sub, candidate_auth in subscriptions:
        if best_row is None:
            best_row = (candidate_sub, candidate_auth)
            continue

        current_sub, current_auth = best_row
        current_expired = _is_subscription_expired(current_sub.expires_at)
        candidate_expired = _is_subscription_expired(candidate_sub.expires_at)

        if current_expired and not candidate_expired:
            best_row = (candidate_sub, candidate_auth)
            continue

        if (not current_sub.active) and candidate_sub.active:
            best_row = (candidate_sub, candidate_auth)
            continue

        if current_sub.active == candidate_sub.active:
            if current_sub.expires_at is None and candidate_sub.expires_at is not None:
                best_row = (candidate_sub, candidate_auth)
            elif (
                current_sub.expires_at is not None
                and candidate_sub.expires_at is not None
            ):
                candidate_expires = _normalize_utc(candidate_sub.expires_at)
                current_expires = _normalize_utc(current_sub.expires_at)
                if (
                    candidate_expires is not None
                    and current_expires is not None
                    and candidate_expires > current_expires
                ):
                    best_row = (candidate_sub, candidate_auth)
            elif (
                current_sub.expires_at == candidate_sub.expires_at
                and current_auth.active is False
                and candidate_auth.active is True
            ):
                best_row = (candidate_sub, candidate_auth)

    return best_row


async def _schedule_user_sync(
    user: user_types,
    site: str,
    *,
    observed_aliases: Sequence[str] = (),
    wait: bool = False,
) -> bool:
    try:
        task = schedule_user_sync(
            user,
            site,
            sync_socials=True,
            observed_aliases=observed_aliases,
        )
        if task is None:
            return False
        if wait:
            return bool(await task)
        return True
    except Exception as exc:
        logger.debug("Failed to schedule user sync: %s", exc, exc_info=True)
        return False


def _normalise_profile_identifier(identifier: str) -> str:
    """Normalise a profile URL identifier without treating it as a user ID yet."""

    return identifier.strip().lstrip("@").casefold()


def _identifier_candidate(
    user: UserModel, match_kind: Literal["user_id", "username", "alias"]
) -> UserIdentifierCandidate:
    return UserIdentifierCandidate(
        user_id=int(user.id),
        username=(user.username or f"u{user.id}"),
        active=bool(user.active),
        last_checked_at=(
            user.last_checked_at.isoformat() if user.last_checked_at else None
        ),
        matched_by=[match_kind],
    )


def _local_profile_identifier_candidates(
    site_db: Any,
    identifier: str,
) -> list[UserIdentifierCandidate]:
    """Return every local account that claims an ID, username, or alias.

    A handle is not unique in historical data, so this intentionally returns a
    candidate set rather than choosing the first canonical username match.
    """

    candidates_by_id: dict[int, UserIdentifierCandidate] = {}

    def add(user: UserModel, match_kind: Literal["user_id", "username", "alias"]):
        candidate = candidates_by_id.get(int(user.id))
        if candidate is None:
            candidates_by_id[int(user.id)] = _identifier_candidate(user, match_kind)
        elif match_kind not in candidate.matched_by:
            candidate.matched_by.append(match_kind)

    with site_db.get_session() as session:
        if identifier.isdigit() and int(identifier) > 0:
            user = session.get(UserModel, int(identifier))
            if user is not None:
                add(user, "user_id")
        else:
            canonical_users = session.exec(
                select(UserModel).where(
                    func.lower(UserModel.username) == identifier,
                )
            ).all()
            for user in canonical_users:
                add(user, "username")

            alias_users = session.exec(
                select(UserModel)
                .join(UserAliasModel, UserAliasModel.user_id == UserModel.id)
                .where(func.lower(UserAliasModel.username) == identifier)
            ).all()
            for user in alias_users:
                add(user, "alias")

    return sorted(
        candidates_by_id.values(),
        key=lambda candidate: (
            "username" not in candidate.matched_by,
            not candidate.active,
            candidate.username.casefold(),
            candidate.user_id,
        ),
    )


def _conflicting_profile_claimant_ids(
    site_db: Any,
    username: str,
    *,
    exclude_user_id: int,
) -> list[int]:
    """Find other local IDs whose current name or aliases claim ``username``."""

    normalized_username = _normalise_profile_identifier(username)
    if not normalized_username:
        return []
    # Both tables index lower(username), so this stays an index lookup.
    with site_db.get_session() as session:
        canonical_ids = (
            select(UserModel.id).where(
                func.lower(UserModel.username) == func.lower(normalized_username),
                UserModel.id != exclude_user_id,
            )
        )
        alias_ids = (
            select(UserAliasModel.user_id).where(
                func.lower(UserAliasModel.username)
                == func.lower(normalized_username),
                UserAliasModel.user_id != exclude_user_id,
            )
        )
        return sorted(
            int(user_id)
            for user_id in session.scalars(canonical_ids.union(alias_ids))
        )


def _retire_missing_profile_claimant(site_db: Any, user_id: int) -> None:
    """Release a stale canonical handle while keeping its lookup history."""

    with site_db.get_session() as session:
        user = session.get(UserModel, user_id)
        if user is None:
            return
        fallback_username = f"u{user_id}"
        record_user_alias(
            session,
            user_id,
            user.username,
            canonical_username=fallback_username,
        )
        user.username = fallback_username
        user.active = False
        user.last_checked_at = datetime.now(UTC)
        user.touch()
        session.add(user)
        session.commit()


async def _reconcile_profile_claimant(
    site: str, user_id: int, *, use_worker_pool: bool = True
) -> None:
    """Refresh a conflicting local claimant by stable ID, never by handle."""

    site_lower = site.strip().lower()
    db_manager = MultiSiteDatabaseManager()
    site_db = db_manager.get_or_create_manager(site_lower)
    lookup = await lookup_site_user(site_lower, user_id, use_worker_pool=use_worker_pool)
    api_user = lookup.user

    if api_user is None:
        if lookup.conclusive_missing:
            await run_database_call(_retire_missing_profile_claimant, site_db, user_id)
        else:
            logger.warning(
                "Unable to confirm conflicting user %s is missing on %s; "
                "preserving its canonical username",
                user_id,
                site_lower,
            )
        return

    await _schedule_user_sync(api_user, site_lower, wait=True)


def _schedule_profile_claimant_reconciliation(
    site: str, user_id: int, *, use_worker_pool: bool = True
) -> None:
    """Deduplicate non-blocking reconciliation of stale username claimants."""

    key = (site.strip().lower(), user_id)
    existing_task = _claimant_reconciliation_tasks.get(key)
    if existing_task is not None and not existing_task.done():
        return

    task = asyncio.create_task(
        _reconcile_profile_claimant(key[0], user_id, use_worker_pool=use_worker_pool),
        name=f"profile-claimant-reconciliation:{key[0]}:{user_id}",
    )
    _claimant_reconciliation_tasks[key] = task

    def finish(completed: asyncio.Task[None]) -> None:
        if _claimant_reconciliation_tasks.get(key) is completed:
            _claimant_reconciliation_tasks.pop(key, None)
        try:
            completed.result()
        except asyncio.CancelledError:
            logger.debug("Profile claimant reconciliation cancelled for %s/%s", *key)
        except Exception:
            logger.exception("Profile claimant reconciliation failed for %s/%s", *key)

    task.add_done_callback(finish)


async def _sync_site_resolved_profile_user(
    site: str,
    api_user: user_types,
    *,
    observed_aliases: Sequence[str] = (),
    use_worker_pool: bool = True,
) -> bool:
    """Persist one site-resolved account and repair conflicting local claimants."""

    site_lower = site.strip().lower()
    synced = await _schedule_user_sync(
        api_user,
        site_lower,
        observed_aliases=observed_aliases,
        wait=True,
    )
    if not synced:
        return False

    resolved_user_id = int(api_user.id)
    current_username = str(getattr(api_user, "username", "") or "").strip()
    if not current_username:
        return True

    try:
        def read_claimants() -> list[int]:
            db_manager = MultiSiteDatabaseManager()
            site_db = db_manager.get_or_create_manager(site_lower)
            return _conflicting_profile_claimant_ids(
                site_db,
                current_username,
                exclude_user_id=resolved_user_id,
            )

        for claimant_id in await run_database_call(read_claimants):
            if use_worker_pool:
                _schedule_profile_claimant_reconciliation(site_lower, claimant_id)
            else:
                await _reconcile_profile_claimant(
                    site_lower, claimant_id, use_worker_pool=False
                )
    except Exception:
        # The resolved account is already committed. A best-effort repair must
        # never turn an otherwise successful profile lookup into a failure.
        logger.exception(
            "Unable to schedule claimant reconciliation for %s/%s",
            site_lower,
            resolved_user_id,
        )
    return True


@router.get("/sites", response_model=list[str])
async def get_supported_sites() -> list[str]:
    """Get list of supported sites for user search.

    Returns:
        List of site names that can be searched
    """
    return SUPPORTED_SITES


async def _get_guest_api(
    site: str,
    *,
    proxy_url: str | None = None,
) -> Any | None:
    """This process's shared anonymous session on the requested route."""
    from ...job_system.guest_sessions import guest_site_api, resolve_guest_auth

    site_api = guest_site_api(site.strip())
    if site_api is None:
        logger.warning("Unsupported site for guest authentication: %s", site)
        return None
    try:
        authed = await resolve_guest_auth(site_api, proxy_url=proxy_url, worker_id="api")
    except Exception as guest_exc:
        logger.warning(
            "Guest authentication failed for %s via %s: %s",
            site,
            "configured proxy" if proxy_url else "direct connection",
            guest_exc,
            exc_info=True,
        )
        return None
    return authed if authed and authed.is_authed() else None


def _configured_profile_proxy_urls() -> tuple[str, ...]:
    """Return the configured proxy URLs in stable, deduplicated order."""

    try:
        from ...config import UltimaScraperCollectionConfig

        config = UltimaScraperCollectionConfig.load_or_create_default_config()
        raw_proxies = getattr(config.settings.network, "proxies", ()) or ()
    except Exception:
        logger.warning("Unable to load configured profile proxies", exc_info=True)
        return ()

    proxy_urls: list[str] = []
    seen: set[str] = set()
    for proxy in raw_proxies:
        if not getattr(proxy, "enabled", True):
            continue
        proxy_url = str(getattr(proxy, "url", "") or "").strip()
        if not proxy_url or proxy_url in seen:
            continue
        seen.add(proxy_url)
        proxy_urls.append(proxy_url)
    return tuple(proxy_urls)


async def lookup_site_user(
    site: str,
    identifier: str | int,
    *,
    use_worker_pool: bool = True,
) -> SiteUserLookupResult:
    """Look up a profile through guest direct and alternate proxy sessions.

    A missing response is only conclusive when every attempted route completed.
    Login failures, request errors, and timeouts therefore cannot retire a saved
    account or release its username. Stored authenticated accounts are never used.
    """

    site_display = _get_site_display_name(site)
    proxy_urls = _configured_profile_proxy_urls()[:PROFILE_LOOKUP_MAX_PROXY_ATTEMPTS]
    routes: tuple[str | None, ...] = (None, *proxy_urls)
    attempted_routes = 0
    completed_routes = 0

    worker_manager = (
        get_backend_manager()
        if use_worker_pool and site_display.lower() == "onlyfans"
        else None
    )

    if worker_manager is not None:
        from types import SimpleNamespace

        from ...manager import wrap_worker_api_data

        response = await worker_manager.submit_worker_api_command(
            site.strip().lower(), "refresh_profile", {"identifier": identifier}, None,
            guest=True, timeout_seconds=PROFILE_REFRESH_WORKER_WAIT_SECONDS,
        )
        if not response.success:
            logger.warning("Profile lookup worker failed for %s/%s: %s", site, identifier, response.message)
            return SiteUserLookupResult(
                user=None, conclusive_missing=False, attempted_routes=0, completed_routes=0
            )
        result = (response.payload or {})["lookups"][str(identifier)]
        data = result.get("user")
        user = None
        if data is not None:
            user = SimpleNamespace(**wrap_worker_api_data(data))
            user.get_socials = lambda: result.get("socials", [])
        return SiteUserLookupResult(
            user=user, conclusive_missing=result["conclusive_missing"],
            attempted_routes=result["attempted_routes"], completed_routes=result["completed_routes"],
        )

    for route_index, proxy_url in enumerate(routes, start=1):
        attempted_routes += 1
        try:
            authed = await asyncio.wait_for(
                _get_guest_api(site_display, proxy_url=proxy_url),
                timeout=PROFILE_LOOKUP_ROUTE_TIMEOUT_SECONDS,
            )
        except TimeoutError:
            logger.warning(
                "Profile route %s timed out while authenticating on %s",
                route_index,
                site_display,
            )
            continue
        except Exception as exc:
            logger.warning(
                "Profile route %s failed while authenticating on %s: %s",
                route_index,
                site_display,
                exc,
                exc_info=True,
            )
            continue

        if authed is None:
            continue

        try:
            user = await asyncio.wait_for(
                authed.get_user(identifier),
                timeout=PROFILE_LOOKUP_ROUTE_TIMEOUT_SECONDS,
            )
        except TimeoutError:
            logger.warning(
                "Profile route %s timed out looking up %s on %s",
                route_index,
                identifier,
                site_display,
            )
            continue
        except Exception as exc:
            logger.warning(
                "Profile route %s failed looking up %s on %s: %s",
                route_index,
                identifier,
                site_display,
                exc,
                exc_info=True,
            )
            continue

        completed_routes += 1
        if user is not None:
            if route_index > 1:
                logger.info(
                    "Resolved profile %s on %s through alternate proxy route %s",
                    identifier,
                    site_display,
                    route_index,
                )
            return SiteUserLookupResult(
                user=user,
                conclusive_missing=False,
                attempted_routes=attempted_routes,
                completed_routes=completed_routes,
            )

    return SiteUserLookupResult(
        user=None,
        conclusive_missing=(
            attempted_routes > 0 and completed_routes == attempted_routes
        ),
        attempted_routes=attempted_routes,
        completed_routes=completed_routes,
    )


@router.get("/search", response_model=UserSearchResponse)
async def search_user(
    username: str = Query(..., description="Username to search for"),
    site: Annotated[str, Query(description="Site to search on (onlyfans, fansly)")] = "onlyfans",
) -> UserSearchResponse:
    """Search for a user by username on a specific site.

    This endpoint looks up a user profile on the specified site
    using the configured authenticated accounts.

    Args:
        username: The username to search for
        site: The site to search on (onlyfans, fansly)

    Returns:
        User details if found
    """
    try:
        # Normalize site name
        site_lower = site.strip().lower()
        if site_lower not in ENABLED_SITE_KEYS:
            raise HTTPException(
                status_code=400,
                detail=f"Unsupported site: {site}. Supported: {', '.join(ENABLED_SITE_KEYS)}",
            )
        site_display = site_title(site_lower)

        # Clean username (remove @ if present)
        username = username.strip().lstrip("@")

        if not username:
            raise HTTPException(status_code=400, detail="Username is required")

        lookup = await lookup_site_user(site_lower, username)
        user = lookup.user

        if not user:
            if not lookup.conclusive_missing:
                return UserSearchResponse(
                    success=False,
                    error=(
                        f"Could not confirm whether '{username}' exists on {site_display}; "
                        "the available direct/proxy routes did not all complete"
                    ),
                )
            return UserSearchResponse(
                success=False, error=f"User '{username}' not found on {site_display}"
            )

        # Extract user info
        result = await _extract_user_info(user, site_display)
        # A platform can resolve a retired handle to the creator's current
        # handle. Persist the requested handle before returning so it is
        # immediately searchable and visible on the profile page.
        await _sync_site_resolved_profile_user(
            site_lower,
            user,
            observed_aliases=(username,),
        )

        return UserSearchResponse(success=True, user=result)

    except HTTPException:
        raise
    except Exception as e:
        logger.exception("User search failed")
        return UserSearchResponse(success=False, error=str(e))


@router.get("/resolve", response_model=UserIdentifierResolutionResponse)
async def resolve_profile_identifier(
    identifier: str = Query(..., min_length=1, description="User ID, username, or alias"),
    site: Annotated[str, Query(description="Site to resolve on")] = "onlyfans",
    page: Annotated[int, Query(ge=1, description="Candidate page")] = 1,
    page_size: Annotated[int, Query(ge=1, le=100, description="Candidates per page")] = 20,
) -> UserIdentifierResolutionResponse:
    """Resolve a profile URL identifier without ever guessing among local claims."""

    site_lower = site.strip().lower()
    if site_lower not in ENABLED_SITE_KEYS:
        return UserIdentifierResolutionResponse(
            success=False,
            status="unavailable",
            page=page,
            page_size=page_size,
            error=f"Unsupported site: {site}",
        )

    normalized_identifier = _normalise_profile_identifier(identifier)
    if not normalized_identifier:
        return UserIdentifierResolutionResponse(
            success=False,
            status="not_found",
            page=page,
            page_size=page_size,
            error="A user ID, username, or alias is required",
        )

    db_manager = MultiSiteDatabaseManager()
    site_db = db_manager.get_or_create_manager(site_lower)
    local_candidates = _local_profile_identifier_candidates(
        site_db,
        normalized_identifier,
    )
    if len(local_candidates) == 1:
        candidate = local_candidates[0]
        return UserIdentifierResolutionResponse(
            success=True,
            status="resolved",
            user_id=candidate.user_id,
            username=candidate.username,
            total=1,
            page=page,
            page_size=page_size,
        )

    if len(local_candidates) > 1:
        start = (page - 1) * page_size
        return UserIdentifierResolutionResponse(
            success=True,
            status="ambiguous",
            candidates=local_candidates[start : start + page_size],
            total=len(local_candidates),
            page=page,
            page_size=page_size,
        )

    lookup_value: str | int = (
        int(normalized_identifier)
        if normalized_identifier.isdigit() and int(normalized_identifier) > 0
        else normalized_identifier
    )
    lookup = await lookup_site_user(site_lower, lookup_value)
    api_user = lookup.user

    if api_user is None and not lookup.conclusive_missing:
        return UserIdentifierResolutionResponse(
            success=False,
            status="unavailable",
            page=page,
            page_size=page_size,
            error=(
                f"Could not resolve '{identifier}' on {_get_site_display_name(site_lower)} "
                "after trying the available direct/proxy routes"
            ),
        )

    if api_user is None:
        return UserIdentifierResolutionResponse(
            success=False,
            status="not_found",
            page=page,
            page_size=page_size,
            error=f"User '{identifier}' not found on {_get_site_display_name(site_lower)}",
        )

    observed_aliases = (
        (normalized_identifier,)
        if isinstance(lookup_value, str)
        else ()
    )
    if not await _sync_site_resolved_profile_user(
        site_lower,
        api_user,
        observed_aliases=observed_aliases,
    ):
        return UserIdentifierResolutionResponse(
            success=False,
            status="unavailable",
            page=page,
            page_size=page_size,
            error=f"Resolved '{identifier}' but could not save its local profile",
        )

    resolved_user_id = int(api_user.id)
    resolved_username = str(
        getattr(api_user, "username", None) or f"u{resolved_user_id}"
    )
    return UserIdentifierResolutionResponse(
        success=True,
        status="resolved",
        user_id=resolved_user_id,
        username=resolved_username,
        total=1,
        page=page,
        page_size=page_size,
    )


async def _extract_user_info(user: Any, site: str) -> UserSearchResult:
    """Extract standardized user info from API user object.

    Args:
        user: User object from the API
        site: Site name

    Returns:
        Standardized user search result
    """
    # Try different attribute names based on site
    user_id = getattr(user, "id", 0)
    username_val = getattr(user, "username", "") or ""
    name = getattr(user, "name", None) or getattr(user, "displayName", None)

    # Avatar
    avatar_url = await get_value(user, "avatar", "avatarUrl", "avatar_url")

    # Header/banner
    header_url = await get_value(user, "header", "headerUrl", "banner")

    # Bio/about
    bio = await get_value(user, "about", "bio", "rawAbout")

    # Verification
    is_verified = bool(await get_value(user, "isVerified", "verified", default=False))

    # Subscription status
    is_subscribed = getattr(
        user, "subscribedByData", None
    ) is not None or await get_value(user, "isSubscribed", default=False)

    # Price
    subscription_price: float | None = None
    try:
        price_val = await get_value(user, "subscribePrice", "subscription_price")
        if price_val is not None:
            subscription_price = float(price_val)
    except (ValueError, TypeError):
        pass

    # Stats
    posts_count = await get_value(user, "postsCount", "posts_count")
    photos_count = await get_value(user, "photosCount", "photos_count")
    videos_count = await get_value(user, "videosCount", "videos_count")

    return UserSearchResult(
        id=user_id,
        username=username_val,
        name=name,
        avatar_url=avatar_url,
        header_url=header_url,
        bio=bio,
        is_verified=is_verified,
        is_subscribed=is_subscribed,
        subscription_price=subscription_price,
        posts_count=posts_count,
        photos_count=photos_count,
        videos_count=videos_count,
        site=site,
    )


class DatabaseUserInfo(BaseModel):
    """User info from local database."""

    id: int
    user_id: int
    username: str
    name: str | None = None
    description: str | None = None
    sex: int | None = None
    gender: int | None = None
    profile_type: int | None = None
    sexual_content: int | None = None
    partner_sex: int | None = None
    partner_gender: int | None = None
    ai_assisted: bool = False
    verified: bool = False
    avatar_url: str | None = None
    header_url: str | None = None
    price: float = 0.0
    post_count: int = 0
    media_count: int = 0
    image_count: int = 0
    video_count: int = 0
    favorite: bool = False
    watched: bool = False
    is_active: bool = True
    is_subscribed: bool = False
    is_pending_order: bool = False
    site: str
    downloaded_at: str | None = None
    last_checked_at: str | None = None


class UsersListResponse(BaseModel):
    """Response for listing users from local database."""

    success: bool
    users: list[DatabaseUserInfo] = []
    total: int | None = 0
    active: int | None = 0
    inactive: int | None = 0
    avg_price: float | None = 0.0
    free: int | None = 0
    paid: int | None = 0
    has_more: bool | None = None
    error: str | None = None


class UserCardKey(BaseModel):
    site: str
    user_id: int = Field(gt=0, lt=2**63)


class UserCardsRequest(BaseModel):
    keys: list[UserCardKey] = Field(max_length=200)


@router.post("/cards")
async def user_cards(payload: UserCardsRequest, background_tasks: BackgroundTasks):
    for key in payload.keys:
        favourites_service.validate_key(key.site.lower(), "user", key.user_id)
    keys: list[dict[str, Any]] = [
        {"site": key.site.lower(), "entity_type": "user", "entity_id": key.user_id}
        for key in payload.keys
    ]

    def read_cards() -> list[dict[str, Any]]:
        from ultima_scraper_db_archive.global_db import global_session
        with global_session() as session:
            metadata = favourites_service.resolve_metadata(session, keys, favourite_users=False)
            return list(metadata.values())

    users = await run_database_call(read_cards)
    queue_cached_profile_refresh(background_tasks, users)
    return {"users": users}


@router.get("/", response_model=UsersListResponse)
async def list_users(
    background_tasks: BackgroundTasks,
    site: Annotated[str | None, Query(description="Filter by site")] = None,
    search: Annotated[str | None, Query(description="Search by identifier (username or user ID)")] = None,
    search_description: Annotated[str | None, Query(description="Search by description")] = None,
    sex: Annotated[list[int] | None, Query(description="Filter by sex (repeatable): 0=female, 1=male, 2=other, -1=null/unset")] = None,
    gender: Annotated[list[int] | None, Query(description="Filter by gender (repeatable): 0=woman, 1=man, 2=other, -1=null/unset")] = None,
    profile_type: Annotated[list[int] | None, Query(description="Filter by profile type (repeatable): 0=solo, 1=couple, 2=group, 3=other, -1=null/unset")] = None,
    sexual_content: Annotated[list[int] | None, Query(description="Filter by sexual content (repeatable): 0=heterosexual, 1=lesbian, 2=gay, 3=bisexual, 4=trans_queer, 5=solo, 6=other, -1=null/unset")] = None,
    active_only: Annotated[bool, Query(description="Only show active users")] = False,
    min_price: Annotated[float | None, Query(description="Minimum price filter")] = None,
    max_price: Annotated[float | None, Query(description="Maximum price filter")] = None,
    min_post_count: Annotated[int | None, Query(description="Minimum post count filter")] = None,
    max_post_count: Annotated[int | None, Query(description="Maximum post count filter")] = None,
    min_image_count: Annotated[int | None, Query(description="Minimum image count filter")] = None,
    max_image_count: Annotated[int | None, Query(description="Maximum image count filter")] = None,
    min_video_count: Annotated[int | None, Query(description="Minimum video count filter")] = None,
    max_video_count: Annotated[int | None, Query(description="Maximum video count filter")] = None,
    subscribed_only: Annotated[bool, Query(description="Only show subscribed users")] = False,
    exclude_subscribed: Annotated[bool, Query(description="Exclude subscribed users")] = False,
    favorite_only: Annotated[bool, Query(description="Only show favorited users")] = False,
    performer_only: Annotated[bool, Query(description="Only show performers")] = False,
    exclude_performers: Annotated[bool, Query(description="Exclude performers")] = False,
    downloaded_only: Annotated[bool, Query(description="Only show downloaded users")] = False,
    exclude_downloaded: Annotated[bool, Query(description="Exclude downloaded users")] = False,
    sort_by: Annotated[str, Query(description="Sort field: id, username, price, post_count, last_checked_at, created_at")] = "id",
    sort_order: Annotated[str, Query(description="Sort order: asc or desc")] = "desc",
    limit: Annotated[int, Query(ge=1, le=500, description="Max results to return")] = 100,
    offset: Annotated[int, Query(ge=0, description="Offset for pagination")] = 0,
    include_stats: Annotated[bool, Query(description="Calculate exact filtered totals; omit for bounded pages")] = True,
    stats_only: Annotated[bool, Query(description="Return exact totals without loading a user page")] = False,
) -> UsersListResponse:
    """List users from the local database.

    Flow:
    1. Search DB for matching users
    2. If no results AND specific search term provided, search site API
    3. If found via API, save to DB
    4. Return DB results

    Args:
        site: Filter by site (onlyfans, fansly)
        search: Search username with LIKE %search%
        active_only: Only return active users
        performer_only: Only return performer users
        exclude_performers: Exclude performer users
        sort_by: Sort field (username, price, post_count, last_checked_at, created_at)
        sort_order: Sort order (asc or desc)
        limit: Maximum number of results
        offset: Offset for pagination

    Returns:
        List of users with their info
    """
    try:
        if sex is not None:
            invalid_sex = [v for v in sex if v not in (-1, 0, 1, 2)]
            if invalid_sex:
                raise HTTPException(
                    status_code=400,
                    detail="Invalid sex filter value(s). Allowed values: -1=null/unset, 0=female, 1=male, 2=other",
                )
        if gender is not None:
            invalid_gender = [v for v in gender if v not in (-1, 0, 1, 2)]
            if invalid_gender:
                raise HTTPException(
                    status_code=400,
                    detail="Invalid gender filter value(s). Allowed values: -1=null/unset, 0=woman, 1=man, 2=other",
                )
        if profile_type is not None:
            invalid_profile_type = [v for v in profile_type if v not in (-1, 0, 1, 2, 3)]
            if invalid_profile_type:
                raise HTTPException(
                    status_code=400,
                    detail="Invalid profile_type filter value(s). Allowed values: -1=null/unset, 0=solo, 1=couple, 2=group, 3=other",
                )
        if sexual_content is not None:
            invalid_sexual_content = [
                v for v in sexual_content if v not in (-1, 0, 1, 2, 3, 4, 5, 6)
            ]
            if invalid_sexual_content:
                raise HTTPException(
                    status_code=400,
                    detail="Invalid sexual_content filter value(s). Allowed values: -1=null/unset, 0=heterosexual, 1=lesbian, 2=gay, 3=bisexual, 4=trans_queer, 5=solo, 6=other",
                )

        if stats_only and not include_stats:
            raise HTTPException(422, "stats_only requires include_stats")

        trimmed_search = search.strip() if isinstance(search, str) and search.strip() else ""
        description_terms = (
            extract_description_terms(search_description)
            if isinstance(search_description, str)
            else []
        )

        db_manager = MultiSiteDatabaseManager()
        all_users: list[DatabaseUserInfo] = []
        total_count = 0
        active_count = 0
        inactive_count = 0
        free_count = 0
        paid_count = 0
        price_total = 0.0
        has_more = False

        sites_to_query = [site.lower()] if site else list(ENABLED_SITE_KEYS)

        if trimmed_search and site and not stats_only:
            site_db = db_manager.get_or_create_manager(site.lower())
            if site_db:
                await _refresh_stale_existing_user(trimmed_search, site, site_db)

        def read_users() -> None:
            nonlocal total_count, active_count, inactive_count
            nonlocal price_total, free_count, paid_count
            nonlocal has_more
            for site_name in sites_to_query:
                site_db = db_manager.get_or_create_manager(site_name)
                if not site_db:
                    continue

                with site_db.get_session() as session:
                    if description_terms and session.get_bind().dialect.name == "postgresql":
                        # Common terms match ~1M price-index rows; at the default 4MB
                        # the BitmapAnd goes lossy and rechecks millions of heap rows.
                        session.connection().exec_driver_sql("SET LOCAL work_mem = '64MB'")

                    def apply_identifier_filter(q: Any) -> Any:
                        return _apply_identifier_filter(q, trimmed_search)

                    def apply_user_info_filters(
                        q: Any, *, include_description: bool = True
                    ) -> Any:
                        if description_terms and include_description:
                            # Match non-empty bio descriptions to allow using GIN trigram indexes
                            current_matches = apply_user_info_filters(
                                sa_select(UserInfoModel.user_id).where(
                                    UserInfoModel.description.isnot(None),
                                    UserInfoModel.description != "",
                                    and_(
                                        *[
                                            UserInfoModel.description.ilike(f"%{term}%")
                                            for term in description_terms
                                        ]
                                    ),
                                ),
                                include_description=False,
                            )
                            historical_matches = sa_select(
                                HistoUserInfoModel.user_id
                            ).where(
                                HistoUserInfoModel.description.isnot(None),
                                HistoUserInfoModel.description != "",
                                and_(
                                    *[
                                        HistoUserInfoModel.description.ilike(f"%{term}%")
                                        for term in description_terms
                                    ]
                                ),
                            )
                            # Performer / active filters stay on the outer query: joining
                            # users here repeated a random users lookup per candidate.
                            # UNION ALL avoids the expensive sort/deduplicate of UNION
                            # while maintaining set semantics inside IN (subquery).
                            q = q.where(
                                UserModel.id.in_(
                                    current_matches.union_all(historical_matches)
                                )
                            )
                        if sex is not None:
                            include_null_sex = -1 in sex
                            concrete_sex = [
                                value for value in sex if value in (0, 1, 2)
                            ]
                            if include_null_sex and concrete_sex:
                                q = q.where(
                                    or_(
                                        UserInfoModel.sex.in_(concrete_sex),
                                        UserInfoModel.partner_sex.in_(concrete_sex),
                                        UserInfoModel.sex.is_(None),
                                    )
                                )
                            elif include_null_sex:
                                q = q.where(UserInfoModel.sex.is_(None))
                            elif concrete_sex:
                                q = q.where(
                                    or_(
                                        UserInfoModel.sex.in_(concrete_sex),
                                        UserInfoModel.partner_sex.in_(concrete_sex),
                                    )
                                )
                        if gender is not None:
                            include_null_gender = -1 in gender
                            concrete_gender = [
                                value for value in gender if value in (0, 1, 2)
                            ]
                            if include_null_gender and concrete_gender:
                                q = q.where(
                                    or_(
                                        UserInfoModel.gender.in_(concrete_gender),
                                        UserInfoModel.partner_gender.in_(concrete_gender),
                                        UserInfoModel.gender.is_(None),
                                    )
                                )
                            elif include_null_gender:
                                q = q.where(UserInfoModel.gender.is_(None))
                            elif concrete_gender:
                                q = q.where(
                                    or_(
                                        UserInfoModel.gender.in_(concrete_gender),
                                        UserInfoModel.partner_gender.in_(concrete_gender),
                                    )
                                )
                        if profile_type is not None:
                            include_null_profile_type = -1 in profile_type
                            concrete_profile_type = [
                                value for value in profile_type if value in (0, 1, 2, 3)
                            ]
                            if include_null_profile_type and concrete_profile_type:
                                q = q.where(
                                    or_(
                                        UserInfoModel.profile_type.in_(concrete_profile_type),
                                        UserInfoModel.profile_type.is_(None),
                                    )
                                )
                            elif include_null_profile_type:
                                q = q.where(UserInfoModel.profile_type.is_(None))
                            elif concrete_profile_type:
                                q = q.where(
                                    UserInfoModel.profile_type.in_(concrete_profile_type)
                                )
                        if sexual_content is not None:
                            include_null_sexual_content = -1 in sexual_content
                            concrete_sexual_content = [
                                value
                                for value in sexual_content
                                if value in (0, 1, 2, 3, 4, 5, 6)
                            ]
                            if include_null_sexual_content and concrete_sexual_content:
                                q = q.where(
                                    or_(
                                        UserInfoModel.sexual_content.in_(
                                            concrete_sexual_content
                                        ),
                                        UserInfoModel.sexual_content.is_(None),
                                    )
                                )
                            elif include_null_sexual_content:
                                q = q.where(UserInfoModel.sexual_content.is_(None))
                            elif concrete_sexual_content:
                                q = q.where(
                                    UserInfoModel.sexual_content.in_(
                                        concrete_sexual_content
                                    )
                                )
                        if min_price is not None:
                            if min_price > 0:
                                q = q.where(UserInfoModel.price >= min_price)
                            elif min_price < 0:
                                q = q.where(
                                    or_(
                                        UserInfoModel.price >= min_price,
                                        UserInfoModel.price.is_(None),
                                    )
                                )
                        if max_price is not None:
                            if max_price >= 0:
                                q = q.where(
                                    or_(
                                        UserInfoModel.price <= max_price,
                                        UserInfoModel.price.is_(None),
                                    )
                                )
                            else:
                                q = q.where(UserInfoModel.price <= max_price)
                        if min_post_count is not None:
                            if min_post_count > 0:
                                q = q.where(UserInfoModel.post_count >= min_post_count)
                            elif min_post_count < 0:
                                q = q.where(
                                    or_(
                                        UserInfoModel.post_count >= min_post_count,
                                        UserInfoModel.post_count.is_(None),
                                    )
                                )
                        if max_post_count is not None:
                            if max_post_count >= 0:
                                q = q.where(
                                    or_(
                                        UserInfoModel.post_count <= max_post_count,
                                        UserInfoModel.post_count.is_(None),
                                    )
                                )
                            else:
                                q = q.where(UserInfoModel.post_count <= max_post_count)
                        if min_image_count is not None:
                            if min_image_count > 0:
                                q = q.where(
                                    UserInfoModel.image_count >= min_image_count
                                )
                            elif min_image_count < 0:
                                q = q.where(
                                    or_(
                                        UserInfoModel.image_count >= min_image_count,
                                        UserInfoModel.image_count.is_(None),
                                    )
                                )
                        if max_image_count is not None:
                            if max_image_count >= 0:
                                q = q.where(
                                    or_(
                                        UserInfoModel.image_count <= max_image_count,
                                        UserInfoModel.image_count.is_(None),
                                    )
                                )
                            else:
                                q = q.where(
                                    UserInfoModel.image_count <= max_image_count
                                )
                        if min_video_count is not None:
                            if min_video_count > 0:
                                q = q.where(
                                    UserInfoModel.video_count >= min_video_count
                                )
                            elif min_video_count < 0:
                                q = q.where(
                                    or_(
                                        UserInfoModel.video_count >= min_video_count,
                                        UserInfoModel.video_count.is_(None),
                                    )
                                )
                        if max_video_count is not None:
                            if max_video_count >= 0:
                                q = q.where(
                                    or_(
                                        UserInfoModel.video_count <= max_video_count,
                                        UserInfoModel.video_count.is_(None),
                                    )
                                )
                            else:
                                q = q.where(
                                    UserInfoModel.video_count <= max_video_count
                                )
                        return q

                    # Join users with their info
                    query = select(UserModel, UserInfoModel).outerjoin(
                        UserInfoModel, UserModel.id == UserInfoModel.user_id
                    )

                    # Apply search filter (wildcard)
                    query = apply_identifier_filter(query)

                    query = apply_user_info_filters(query)

                    if subscribed_only:
                        query = query.where(
                            exists(
                                select(1).where(
                                    SubscriptionModel.user_id == UserModel.id,
                                    SubscriptionModel.active.is_(True),
                                )
                            )
                        )
                    elif exclude_subscribed:
                        query = query.where(
                            ~exists(
                                select(1).where(
                                    SubscriptionModel.user_id == UserModel.id,
                                    SubscriptionModel.active.is_(True),
                                )
                            )
                        )

                    # Apply active filter
                    if active_only:
                        query = query.where(UserModel.active.is_(True))
                    if favorite_only:
                        favourites_service.ensure_active(session, site_name)
                        query = query.join(FavouriteModel, and_(FavouriteModel.site == site_name, FavouriteModel.entity_type == "user", FavouriteModel.entity_id == UserModel.id))
                    if performer_only:
                        query = query.where(UserModel.performer.is_(True))
                    elif exclude_performers:
                        query = query.where(UserModel.performer.is_(False))
                    if downloaded_only:
                        query = query.where(
                            or_(
                                UserModel.downloaded_at.is_not(None),
                                UserInfoModel.downloaded_at.is_not(None),
                            )
                        )
                    elif exclude_downloaded:
                        query = query.where(
                            and_(
                                UserModel.downloaded_at.is_(None),
                                UserInfoModel.downloaded_at.is_(None),
                            )
                        )

                    if include_stats:
                        # Get all aggregate counts in a single query using conditional aggregation
                        # Five aggregates: select() is typed for at most four.
                        stats_query: SQLModelSelect[UserStatsRow] = (
                            SQLModelSelect[UserStatsRow](
                                func.count(UserModel.id),
                                func.sum(case((UserModel.active.is_(True), 1), else_=0)),
                                func.sum(case((UserModel.active.is_(False), 1), else_=0)),
                                func.sum(func.coalesce(UserInfoModel.price, 0.0)),
                                func.sum(
                                    case(
                                        (func.coalesce(UserInfoModel.price, 0.0) <= 0.0, 1),
                                        else_=0,
                                    )
                                ),
                            )
                            .select_from(UserModel)
                            .outerjoin(UserInfoModel, UserModel.id == UserInfoModel.user_id)
                        )
                        stats_query = apply_user_info_filters(stats_query)
                        if subscribed_only:
                            stats_query = stats_query.where(
                                exists(
                                    select(1).where(
                                        SubscriptionModel.user_id == UserModel.id,
                                        SubscriptionModel.active.is_(True),
                                    )
                                )
                            )
                        elif exclude_subscribed:
                            stats_query = stats_query.where(
                                ~exists(
                                    select(1).where(
                                        SubscriptionModel.user_id == UserModel.id,
                                        SubscriptionModel.active.is_(True),
                                    )
                                )
                            )
                        stats_query = apply_identifier_filter(stats_query)
                        if active_only:
                            stats_query = stats_query.where(UserModel.active.is_(True))
                        if favorite_only:
                            stats_query = stats_query.join(FavouriteModel, and_(FavouriteModel.site == site_name, FavouriteModel.entity_type == "user", FavouriteModel.entity_id == UserModel.id))
                        if performer_only:
                            stats_query = stats_query.where(UserModel.performer.is_(True))
                        elif exclude_performers:
                            stats_query = stats_query.where(UserModel.performer.is_(False))
                        if downloaded_only:
                            stats_query = stats_query.where(
                                or_(
                                    UserModel.downloaded_at.is_not(None),
                                    UserInfoModel.downloaded_at.is_not(None),
                                )
                            )
                        elif exclude_downloaded:
                            stats_query = stats_query.where(
                                and_(
                                    UserModel.downloaded_at.is_(None),
                                    UserInfoModel.downloaded_at.is_(None),
                                )
                            )

                        compiled_stats = stats_query.compile()
                        stats_key = (site_name, session.get_bind(), str(compiled_stats),
                                     json.dumps(compiled_stats.params, sort_keys=True, default=str))
                        stats_row = user_stats_cache.get(
                            stats_key,
                            lambda query=stats_query: session.exec(query).one(),
                        )
                        (
                            raw_total,
                            raw_active,
                            raw_inactive,
                            raw_price_sum,
                            raw_free,
                        ) = stats_row

                        site_total = int(raw_total or 0)
                        site_active = int(raw_active or 0)
                        site_inactive = 0 if active_only else int(raw_inactive or 0)
                        site_price_sum = float(raw_price_sum or 0.0)
                        site_free = int(raw_free or 0)
                        site_paid = max(0, site_total - site_free)

                        total_count += site_total
                        active_count += site_active
                        inactive_count += site_inactive
                        price_total += site_price_sum
                        free_count += site_free
                        paid_count += site_paid

                    if stats_only:
                        continue

                    postgres = session.get_bind().dialect.name == "postgresql"
                    can_probe = (
                        postgres
                        and active_only and performer_only
                        and not trimmed_search and not description_terms
                        and not favorite_only and not downloaded_only
                        and not exclude_downloaded
                    )
                    paid_videos = (
                        min_price is not None and min_price > 0
                        and min_video_count is not None and min_video_count > 0
                    )
                    # These match few users, which are quicker to find first and
                    # sort afterwards than to come across along an index.
                    few_matches = bool(
                        trimmed_search or description_terms or favorite_only
                        or downloaded_only or subscribed_only
                        or any(
                            values and -1 not in values
                            for values in (sex, gender, profile_type, sexual_content)
                        )
                    )

                    def stage_ids(
                        stage: UserSortStage, stage_offset: int, stage_limit: int,
                        query: Any = query, can_probe: bool = can_probe,
                        paid_videos: bool = paid_videos,
                    ) -> Select[tuple[int]]:
                        if stage.where is not None:
                            query = query.where(stage.where)
                        return user_page_ids(
                            query.order_by(stage.order), stage.order,
                            stage_offset, stage_limit,
                            profile_probe=can_probe and stage.user_ordered
                            and (stage.rest or paid_videos),
                        )

                    def read_ids(
                        stage: UserSortStage, stage_offset: int, stage_limit: int,
                        steer: bool = postgres and not few_matches,
                    ) -> list[int]:
                        steer = steer and stage.keep_index_order
                        if steer:
                            session.connection().execute(text("SET LOCAL enable_sort = off"))
                        found = session.exec(
                            cast(Any, stage_ids(stage, stage_offset, stage_limit))
                        ).all()
                        if steer:
                            session.connection().execute(text("SET LOCAL enable_sort = on"))
                        return [row[0] for row in found]

                    results = load_user_rows(
                        session,
                        read_staged_page(
                            user_sort_stages(
                                sort_by, sort_order.lower() == "desc",
                                min_price=min_price, min_post_count=min_post_count,
                            ),
                            offset,
                            limit + 1,
                            read_ids,
                            lambda stage, most: len(read_ids(stage, 0, most)),
                        ),
                    )
                    has_more = has_more or len(results) > limit
                    results = results[:limit]

                    # Optimized bulk check for pending/processing orders
                    user_ids = [u.id for u, _ in results]
                    pending_order_user_ids: set[int] = set()
                    latest_media_by_user_id: dict[int, UserProfileMediaModel] = {}
                    subscribed_user_ids: set[int] = set()
                    if user_ids:
                        from .orders import OrderedPerformerModel, create_orders_session

                        latest_media_subquery = (
                            select(
                                UserProfileMediaModel.user_id.label("user_id"),
                                func.max(UserProfileMediaModel.created_at).label(
                                    "created_at"
                                ),
                            )
                            .where(UserProfileMediaModel.user_id.in_(user_ids))
                            .group_by(UserProfileMediaModel.user_id)
                            .subquery()
                        )
                        # Several snapshots can share a timestamp. Select one
                        # deterministic ID per user before transferring any rows.
                        latest_media_ids = (
                            select(func.max(UserProfileMediaModel.id).label("id"))
                            .join(
                                latest_media_subquery,
                                and_(
                                    UserProfileMediaModel.user_id
                                    == latest_media_subquery.c.user_id,
                                    UserProfileMediaModel.created_at
                                    == latest_media_subquery.c.created_at,
                                ),
                            )
                            .group_by(UserProfileMediaModel.user_id)
                            .subquery()
                        )
                        latest_media_rows = session.exec(
                            select(UserProfileMediaModel).join(
                                latest_media_ids,
                                UserProfileMediaModel.id == latest_media_ids.c.id,
                            )
                        ).all()
                        latest_media_by_user_id = {
                            row.user_id: row for row in latest_media_rows
                        }

                        subscribed_user_ids = set(
                            cast(
                                list[int],
                                session.exec(
                                    select(SubscriptionModel.user_id)
                                    .where(
                                        SubscriptionModel.user_id.in_(user_ids),
                                        SubscriptionModel.active.is_(True),
                                    )
                                    .distinct()
                                ).all(),
                            )
                        )

                        with create_orders_session() as orders_session:
                            orders_query = orders_session.query(
                                OrderedPerformerModel.user_id
                            ).filter(
                                OrderedPerformerModel.user_id.in_(user_ids),
                                OrderedPerformerModel.status.in_(
                                    ["pending", "processing"]
                                ),
                            )
                            if hasattr(orders_query, "distinct"):
                                orders_query = orders_query.distinct()
                            pending_items = cast(
                                list[tuple[int]],
                                orders_query.all(),
                            )
                            pending_order_user_ids = {row[0] for row in pending_items}

                    favourited_ids = favourites_service.user_states(session, site_name, [u for u, _ in results])
                    for user, info in results:
                        latest_media = latest_media_by_user_id.get(user.id)
                        is_subscribed = user.id in subscribed_user_ids
                        # Older downloads only recorded the date on user_infos.
                        downloaded_at = user.downloaded_at or (
                            info.downloaded_at if info else None
                        )

                        user_data = DatabaseUserInfo(
                            id=user.id,
                            user_id=user.id,
                            username=user.username or f"user_{user.id}",
                            name=info.name if info else None,
                            description=info.description if info else None,
                            sex=getattr(info, "sex", None) if info else None,
                            gender=getattr(info, "gender", None) if info else None,
                            profile_type=getattr(info, "profile_type", None) if info else None,
                            sexual_content=getattr(info, "sexual_content", None) if info else None,
                            partner_sex=getattr(info, "partner_sex", None) if info else None,
                            partner_gender=getattr(info, "partner_gender", None) if info else None,
                            ai_assisted=bool(getattr(info, "ai_assisted", False)) if info else False,
                            verified=bool(getattr(info, "verified", False)) if info else False,
                            avatar_url=latest_media.avatar_url
                            if latest_media
                            else None,
                            header_url=latest_media.header_url
                            if latest_media
                            else None,
                            price=info.price if info else 0.0,
                            post_count=info.post_count if info else 0,
                            media_count=info.media_count if info else 0,
                            image_count=info.image_count if info else 0,
                            video_count=info.video_count if info else 0,
                            favorite=user.id in favourited_ids,
                            watched=bool(user.watched),
                            is_active=user.active,
                            is_subscribed=is_subscribed,
                            is_pending_order=user.id in pending_order_user_ids,
                            site=site_name,
                            downloaded_at=(
                                downloaded_at.isoformat() if downloaded_at else None
                            ),
                            last_checked_at=(
                                user.last_checked_at.isoformat()
                                if user.last_checked_at
                                else None
                            ),
                        )
                        all_users.append(user_data)

        await run_database_call(read_users)

        # If no results found and we have a specific site+search, try API search.
        # Explicit username lookup should still work even when list filters are active.
        if not stats_only and not all_users and trimmed_search and site:
            logger.info(
                f"No DB results for '{trimmed_search}' on {site}, trying API search..."
            )
            api_user = await _search_and_save_user(trimmed_search, site, db_manager)
            if api_user:
                all_users.append(api_user)
                total_count = 1
                active_count = 1 if api_user.is_active else 0
                inactive_count = 0 if api_user.is_active else 1
                price_total = float(api_user.price)
                free_count = 1 if float(api_user.price) <= 0.0 else 0
                paid_count = 0 if free_count else 1

        avg_price = (price_total / total_count) if total_count > 0 else 0.0
        if active_only:
            inactive_count = 0

        if not stats_only:
            queue_cached_profile_refresh(background_tasks, all_users)

        return UsersListResponse(
            success=True,
            users=all_users,
            total=total_count if include_stats else None,
            active=active_count if include_stats else None,
            inactive=inactive_count if include_stats else None,
            avg_price=round(avg_price, 2) if include_stats else None,
            free=free_count if include_stats else None,
            paid=paid_count if include_stats else None,
            has_more=None if stats_only else has_more,
        )

    except Exception as e:
        logger.exception("Failed to list users")
        return UsersListResponse(
            success=False,
            error=str(e),
        )


class UserProfileMediaInfo(BaseModel):
    """Profile media history entry."""

    id: int
    avatar_url: str | None = None
    header_url: str | None = None
    created_at: str | None = None


class SocialInfo(BaseModel):
    """Social media link info."""

    site: str
    identifier: str


class DetailedUserInfo(BaseModel):
    """Full user profile info (extends DatabaseUserInfo with extra fields)."""

    id: int
    user_id: int
    username: str
    name: str | None = None
    description: str | None = None
    avatar_url: str | None = None
    header_url: str | None = None
    price: float = 0.0
    post_count: int = 0
    media_count: int = 0
    image_count: int = 0
    video_count: int = 0
    audio_count: int = 0
    stream_count: int = 0
    archived_post_count: int = 0
    subscribers_count: int = 0
    favourited_count: int = 0
    favourites_count: int = 0
    size: int = 0
    display_size: int = 0
    estimated_size: int | None = None
    size_source: str = "unknown"
    statistics_bucket_date: str | None = None
    location: str | None = None
    website: str | None = None
    sex: int | None = None
    gender: int | None = None
    profile_type: int | None = None
    sexual_content: int | None = None
    partner_sex: int | None = None
    partner_gender: int | None = None
    ai_assisted: bool = False
    verified: bool = False
    promotion: bool = False
    is_active: bool = True
    is_subscribed: bool = False
    subscription_expires_at: str | None = None
    balance: float = 0.0
    spend: bool = False
    performer: bool = False
    favorite: bool = False
    watched: bool = False
    site: str
    join_date: str | None = None
    downloaded_at: str | None = None
    first_downloaded_at: str | None = None
    last_checked_at: str | None = None
    created_at: str | None = None
    profile_media_history: list[UserProfileMediaInfo] = []
    socials: list[SocialInfo] = []


class DetailedUserResponse(BaseModel):
    """Response for detailed user profile."""

    success: bool
    user: DetailedUserInfo | None = None
    error: str | None = None
    is_stale: bool = False
    is_refreshing: bool = False
    refresh_error: str | None = None


class UserUpdateRequest(BaseModel):
    """Fields that can be updated for a user profile."""

    username: str | None = None
    name: str | None = None
    alias: str | None = None
    description: str | None = None
    sex: int | None = None
    gender: int | None = None
    profile_type: int | None = None
    sexual_content: int | None = None
    partner_sex: int | None = None
    partner_gender: int | None = None
    favorite: bool | None = None
    ai_assisted: bool | None = None
    verified: bool | None = None


class UserUpdateResponse(BaseModel):
    """Response for user update operations."""

    success: bool
    user_id: int | None = None
    site: str | None = None
    username: str | None = None
    name: str | None = None
    alias: str | None = None
    description: str | None = None
    sex: int | None = None
    gender: int | None = None
    profile_type: int | None = None
    sexual_content: int | None = None
    partner_sex: int | None = None
    partner_gender: int | None = None
    favorite: bool | None = None
    ai_assisted: bool | None = None
    verified: bool | None = None
    error: str | None = None


@router.patch("/{user_id}", response_model=UserUpdateResponse)
async def update_user_profile(
    user_id: int,
    payload: UserUpdateRequest,
    site: Annotated[str, Query(description="Site to update (onlyfans, fansly)")] = "onlyfans",
) -> UserUpdateResponse:
    """Update editable user profile fields stored in local DB."""
    try:
        site_lower = site.strip().lower()
        db_manager = MultiSiteDatabaseManager()
        site_db = db_manager.get_or_create_manager(site_lower)

        if not site_db:
            return UserUpdateResponse(
                success=False,
                error=f"Site '{site}' not found",
            )

        provided_fields = set(payload.model_fields_set)
        editable_fields = {
            "username",
            "name",
            "alias",
            "description",
            "sex",
            "gender",
            "profile_type",
            "sexual_content",
            "partner_sex",
            "partner_gender",
            "favorite",
            "ai_assisted",
            "verified",
        }
        requested_updates = provided_fields.intersection(editable_fields)
        info_fields = {
            "name",
            "description",
            "sex",
            "gender",
            "profile_type",
            "sexual_content",
            "partner_sex",
            "partner_gender",
            "ai_assisted",
            "verified",
        }

        if not requested_updates:
            return UserUpdateResponse(
                success=False,
                error="No editable fields were provided",
            )

        if "sex" in requested_updates and payload.sex not in (None, 0, 1, 2):
            raise HTTPException(
                status_code=400,
                detail="Invalid sex value. Allowed values: 0=female, 1=male, 2=other, null=unset",
            )
        if "gender" in requested_updates and payload.gender not in (None, 0, 1, 2):
            raise HTTPException(
                status_code=400,
                detail="Invalid gender value. Allowed values: 0=woman, 1=man, 2=other, null=unset",
            )
        if "partner_sex" in requested_updates and payload.partner_sex not in (None, 0, 1, 2):
            raise HTTPException(
                status_code=400,
                detail="Invalid partner_sex value. Allowed values: 0=female, 1=male, 2=other, null=unset",
            )
        if "partner_gender" in requested_updates and payload.partner_gender not in (None, 0, 1, 2):
            raise HTTPException(
                status_code=400,
                detail="Invalid partner_gender value. Allowed values: 0=woman, 1=man, 2=other, null=unset",
            )
        if "profile_type" in requested_updates and payload.profile_type not in (None, 0, 1, 2, 3):
            raise HTTPException(
                status_code=400,
                detail="Invalid profile_type value. Allowed values: 0=solo, 1=couple, 2=group, 3=other, null=unset",
            )
        if "sexual_content" in requested_updates and payload.sexual_content not in (
            None,
            0,
            1,
            2,
            3,
            4,
            5,
            6,
        ):
            raise HTTPException(
                status_code=400,
                detail="Invalid sexual_content value. Allowed values: 0=heterosexual, 1=lesbian, 2=gay, 3=bisexual, 4=trans_queer, 5=solo, 6=other, null=unset",
            )

        with site_db.get_session() as session:
            user = session.exec(
                select(UserModel).where(UserModel.id == user_id)
            ).first()
            if not user:
                return UserUpdateResponse(
                    success=False,
                    error=f"User {user_id} not found on {site_lower}",
                )

            info = session.exec(
                select(UserInfoModel).where(UserInfoModel.user_id == user_id)
            ).first()
            if info is None and requested_updates.intersection(info_fields):
                info = UserInfoModel(user_id=user_id)
                session.add(info)
                session.flush()

            normalized_alias: str | None = None

            if "username" in requested_updates:
                candidate_username = (
                    payload.username.strip().lstrip("@") if payload.username else ""
                )
                if not candidate_username:
                    raise HTTPException(status_code=400, detail="Username is required")
                current_username = (user.username or "").strip().lstrip("@")
                if candidate_username.casefold() != current_username.casefold():
                    record_user_alias(
                        session,
                        user_id,
                        current_username,
                        canonical_username=candidate_username,
                    )
                    user.username = candidate_username

            if "name" in requested_updates:
                if info is None:
                    info = UserInfoModel(user_id=user_id)
                    session.add(info)
                    session.flush()
                info.name = payload.name
            if "description" in requested_updates:
                if info is None:
                    info = UserInfoModel(user_id=user_id)
                    session.add(info)
                    session.flush()
                info.description = payload.description
            if "sex" in requested_updates:
                if info is None:
                    info = UserInfoModel(user_id=user_id)
                    session.add(info)
                    session.flush()
                info.sex = payload.sex
            if "gender" in requested_updates:
                if info is None:
                    info = UserInfoModel(user_id=user_id)
                    session.add(info)
                    session.flush()
                info.gender = payload.gender
            if "profile_type" in requested_updates:
                if info is None:
                    info = UserInfoModel(user_id=user_id)
                    session.add(info)
                    session.flush()
                info.profile_type = payload.profile_type
            if "sexual_content" in requested_updates:
                if info is None:
                    info = UserInfoModel(user_id=user_id)
                    session.add(info)
                    session.flush()
                info.sexual_content = payload.sexual_content
            if "partner_sex" in requested_updates:
                if info is None:
                    info = UserInfoModel(user_id=user_id)
                    session.add(info)
                    session.flush()
                info.partner_sex = payload.partner_sex
            if "partner_gender" in requested_updates:
                if info is None:
                    info = UserInfoModel(user_id=user_id)
                    session.add(info)
                    session.flush()
                info.partner_gender = payload.partner_gender
            if "ai_assisted" in requested_updates:
                if info is None:
                    info = UserInfoModel(user_id=user_id)
                    session.add(info)
                    session.flush()
                # The column is NOT NULL; an explicit null clears the flag.
                info.ai_assisted = bool(payload.ai_assisted)
            if "verified" in requested_updates:
                if info is None:
                    info = UserInfoModel(user_id=user_id)
                    session.add(info)
                    session.flush()
                info.verified = bool(payload.verified)
            if "favorite" in requested_updates:
                favourites_service.set_user_state(session, site_lower, user, bool(payload.favorite))
            if "alias" in requested_updates:
                candidate_alias = (
                    payload.alias.strip().lstrip("@") if payload.alias else ""
                )
                canonical_username = (user.username or "").strip().lstrip("@")
                if (
                    candidate_alias
                    and candidate_alias.lower() != canonical_username.lower()
                ):
                    record_user_alias(
                        session,
                        user_id,
                        candidate_alias,
                        canonical_username=canonical_username,
                    )
                    normalized_alias = candidate_alias

            if info is not None:
                session.add(info)
            session.add(user)
            session.commit()
            user_stats_cache.invalidate_site(site_lower)
            if info is not None:
                session.refresh(info)
            session.refresh(user)

            if "favorite" in requested_updates:
                from ...redis_events import publish_ws_event
                from ..dependencies import get_backend_instance
                try:
                    instance = await get_backend_instance()
                    await publish_ws_event(getattr(instance, "redis", None), {"type": "favourite_changed", "site": site_lower, "entity_type": "user", "entity_id": user_id})
                except Exception:
                    # The state is committed. Focus/reconnect checks recover a
                    # missed hint without reporting the successful edit as failed.
                    logger.warning("Unable to publish committed favourite change", exc_info=True)

            return UserUpdateResponse(
                success=True,
                user_id=user_id,
                site=site_lower,
                username=user.username,
                name=info.name if info else None,
                alias=normalized_alias,
                description=info.description if info else None,
                sex=info.sex if info else None,
                gender=info.gender if info else None,
                profile_type=info.profile_type if info else None,
                sexual_content=info.sexual_content if info else None,
                partner_sex=info.partner_sex if info else None,
                partner_gender=info.partner_gender if info else None,
                favorite=favourites_service.user_state(session, site_lower, user),
                ai_assisted=info.ai_assisted if info else None,
                verified=info.verified if info else None,
            )

    except HTTPException:
        raise
    except Exception as e:
        logger.exception("Failed to update user profile")
        return UserUpdateResponse(success=False, error=str(e))


# ── Eligible auth accounts for a performer ────────────────


class EligibleAuth(BaseModel):
    """An auth account that has subscription history with a performer."""

    auth_id: int
    auth_username: str | None = None
    is_active: bool = True
    preferred: bool = False


class EligibleAuthsResponse(BaseModel):
    """Response listing auth accounts with performer subscription history."""

    auths: list[EligibleAuth] = []
    error: str | None = None


class PreferredAuthRequest(BaseModel):
    """The account jobs for a creator use first; null clears the choice."""

    auth_id: int | None


class PreferredAuthResponse(BaseModel):
    """The creator's preferred account after the change."""

    user_id: int
    site: str
    auth_id: int | None


class UserProfileRefreshResponse(BaseModel):
    """Acknowledgement for an operator-requested profile refresh."""

    accepted: bool
    is_refreshing: bool
    error: str | None = None


@router.get("/{user_id}/eligible-auths", response_model=EligibleAuthsResponse)
async def get_eligible_auths(
    user_id: int,
    site: Annotated[str, Query(description="Site name (onlyfans, fansly)")] = "onlyfans",
) -> EligibleAuthsResponse:
    """Return auth accounts that have subscription history with this performer.

    Used by the frontend to let the user pick which auth to use for S+D jobs.
    Active subscriptions are preferred operationally, but an expired historical
    subscription is still a valid explicit auth choice for profile S+D jobs.
    Accounts come in the order jobs try them, the creator's preferred one
    (``preferred: true``) first.
    """
    from ...job_system.subscription_validation import get_subscribed_auths

    def read_auths() -> EligibleAuthsResponse:
        site_lower = site.strip().lower()
        db_manager = MultiSiteDatabaseManager()
        site_db = db_manager.get_or_create_manager(site_lower)

        if not site_db:
            return EligibleAuthsResponse(error=f"Site '{site}' not supported")

        with site_db.get_session() as session:
            subs = get_subscribed_auths(session, user_id, include_expired=True)
            preferred_auth_id = session.exec(
                select(UserModel.preferred_auth_id).where(UserModel.id == user_id)
            ).first()

        return EligibleAuthsResponse(
            auths=[
                EligibleAuth(
                    auth_id=s.auth_id,
                    auth_username=s.auth_username,
                    is_active=s.is_active,
                    preferred=preferred_auth_id is not None
                    and s.auth_id == preferred_auth_id,
                )
                for s in subs
            ],
        )

    return await run_database_call(read_auths)


@router.put("/{user_id}/preferred-auth", response_model=PreferredAuthResponse)
async def set_preferred_auth(
    user_id: int,
    payload: PreferredAuthRequest,
    site: Annotated[str, Query(description="Site name (onlyfans, fansly)")] = "onlyfans",
) -> PreferredAuthResponse:
    """Set the account jobs for this creator use first when they name none.

    ``auth_id`` must be an active account on the creator's site; null clears
    the choice, so jobs fall back to the longest-running subscription.
    """
    site_lower = site.strip().lower()
    site_db = MultiSiteDatabaseManager().get_or_create_manager(site_lower)
    if not site_db:
        raise HTTPException(status_code=404, detail=f"Site '{site}' not supported")

    def write_preference() -> PreferredAuthResponse:
        with site_db.get_session() as session:
            user = session.get(UserModel, user_id)
            if user is None:
                raise HTTPException(
                    status_code=404, detail=f"User {user_id} not found on {site_lower}"
                )
            if payload.auth_id is not None:
                account = session.exec(
                    select(UserAuthModel.id).where(
                        UserAuthModel.user_id == payload.auth_id,
                        UserAuthModel.active.is_(True),
                    )
                ).first()
                if account is None:
                    raise HTTPException(
                        status_code=400,
                        detail=f"Auth {payload.auth_id} is not an active {site_lower} account",
                    )
            user.preferred_auth_id = payload.auth_id
            session.add(user)
            session.commit()
            return PreferredAuthResponse(
                user_id=user_id, site=site_lower, auth_id=payload.auth_id
            )

    return await run_database_call(write_preference)


@router.post("/{user_id}/refresh", response_model=UserProfileRefreshResponse)
async def refresh_user_profile(
    user_id: int,
    site: Annotated[str, Query(description="Site to refresh (onlyfans, fansly)")] = "onlyfans",
) -> UserProfileRefreshResponse:
    """Request a deduplicated background refresh for a saved profile."""

    site_lower = site.strip().lower()
    db_manager = MultiSiteDatabaseManager()
    site_db = db_manager.get_or_create_manager(site_lower)
    if not site_db:
        return UserProfileRefreshResponse(
            accepted=False,
            is_refreshing=False,
            error=f"Site '{site}' not found",
        )

    def user_exists() -> bool:
        with site_db.get_session() as session:
            return session.get(UserModel, user_id) is not None

    if not await run_database_call(user_exists):
        return UserProfileRefreshResponse(
            accepted=False,
            is_refreshing=False,
            error=f"User {user_id} not found on {site}",
        )

    is_refreshing = ensure_profile_refresh_started(
        site_lower,
        user_id,
        site_db,
        force=True,
    )
    return UserProfileRefreshResponse(
        accepted=is_refreshing,
        is_refreshing=is_refreshing,
    )


@router.get("/{user_id}", response_model=DetailedUserResponse)
async def get_user_profile(
    user_id: int,
    backend: Annotated[BackendInstance, Depends(get_backend_instance)],
    site: Annotated[str, Query(description="Site to look up (onlyfans, fansly)")] = "onlyfans",
) -> DetailedUserResponse:
    """Get detailed profile information for a single user.

    Args:
        user_id: The database ID of the user
        site: Site name (onlyfans, fansly)

    Returns:
        Full user profile with all available details
    """
    try:
        db_manager = MultiSiteDatabaseManager()
        site_lower = site.strip().lower()
        site_db = db_manager.get_or_create_manager(site_lower)

        if not site_db:
            return DetailedUserResponse(
                success=False,
                error=f"Site '{site}' not found",
            )

        def read_profile_state() -> tuple[bool, bool]:
            found_in_db = False
            needs_api_refresh = False
            with site_db.get_session() as session:
                result = session.exec(
                    select(UserModel.id, UserModel.last_checked_at).where(
                        UserModel.id == user_id
                    )
                ).first()
                if result:
                    found_in_db = True
                    needs_api_refresh = needs_user_refresh(result[1])

            return found_in_db, needs_api_refresh

        found_in_db, needs_api_refresh = await run_database_call(read_profile_state)

        profile_refreshing = False
        if found_in_db and needs_api_refresh:
            logger.info(
                "User %s on %s is stale; returning the saved snapshot and refreshing in the background",
                user_id,
                site_lower,
            )
            profile_refreshing = ensure_profile_refresh_started(
                site_lower,
                user_id,
                site_db,
            )
        elif not found_in_db:
            logger.info(f"User {user_id} not found in DB for {site}, trying API...")
            lookup = await lookup_site_user(site_lower, user_id)
            if lookup.user:
                await _sync_site_resolved_profile_user(site_lower, lookup.user)

        # Resolve cache/statistics availability before opening the profile read
        # transaction. This may await Redis or a background database lookup and
        # must not leave a PgBouncer server connection idle in transaction.
        try:
            statistics_availability = (
                await StatisticsService.get_statistics_availability(
                    site_lower,
                    redis_manager=backend.redis,
                    schedule_if_missing=True,
                )
            )
        except Exception as exc:
            logger.warning(
                "Failed to preload profile statistics for %s/%s: %s",
                site_lower,
                user_id,
                exc,
                exc_info=True,
            )
            statistics_availability = None

        def read_profile_data() -> DetailedUserInfo | None:
            # Query user data to build response (runs after potential API sync)
            with site_db.get_session() as session:
                result = session.exec(
                    select(UserModel, UserInfoModel)
                    .outerjoin(UserInfoModel, UserModel.id == UserInfoModel.user_id)
                    .where(UserModel.id == user_id)
                ).first()

                if not result:
                    return None

                user, info = result

                # Get profile media history (most recent first, up to 20)
                profile_media_records = session.exec(
                    select(UserProfileMediaModel)
                    .where(UserProfileMediaModel.user_id == user.id)
                    .order_by(
                        UserProfileMediaModel.created_at.desc(),
                        UserProfileMediaModel.id.desc(),
                    )
                    .limit(20)
                ).all()

                latest_media = (
                    profile_media_records[0] if profile_media_records else None
                )

                social_records = session.exec(
                    select(SocialModel).where(SocialModel.user_id == user.id)
                ).all()
                subscription_rows = cast(
                    list[SubscriptionWithAuthRow],
                    session.exec(
                        select(SubscriptionModel, UserAuthModel)
                        .join(
                            UserAuthModel,
                            SubscriptionModel.subscriber_id == UserAuthModel.user_id,
                        )
                        .where(
                            SubscriptionModel.user_id == user.id,
                            UserAuthModel.active.is_(True),
                        )
                    ).all(),
                )

                canonical_subscription = _select_profile_subscription(subscription_rows)
                active_subscription = any(
                    sub.active and not _is_subscription_expired(sub.expires_at)
                    for sub, _ in subscription_rows
                )

                socials = [
                    SocialInfo(site=s.site, identifier=s.identifier)
                    for s in social_records
                ]

                profile_media_history = [
                    UserProfileMediaInfo(
                        id=pm.id,
                        avatar_url=pm.avatar_url,
                        header_url=pm.header_url,
                        created_at=(
                            pm.created_at.isoformat() if pm.created_at else None
                        ),
                    )
                    for pm in profile_media_records
                ]

                resolved_size = StatisticsService.resolve_user_size_from_statistics(
                    session=session,
                    user_id=user.id,
                    site=site_lower,
                    stored_size=info.size if info else 0,
                    media_count=info.media_count if info else 0,
                    image_count=info.image_count if info else 0,
                    video_count=info.video_count if info else 0,
                    audio_count=info.audio_count if info else 0,
                    stream_count=info.stream_count if info else 0,
                    statistics_availability=statistics_availability,
                )

                user_data = DetailedUserInfo(
                    id=user.id,
                    user_id=user.id,
                    username=user.username or f"user_{user.id}",
                    name=info.name if info else None,
                    description=info.description if info else None,
                    avatar_url=latest_media.avatar_url if latest_media else None,
                    header_url=latest_media.header_url if latest_media else None,
                    price=info.price if info else 0.0,
                    post_count=info.post_count if info else 0,
                    media_count=info.media_count if info else 0,
                    image_count=info.image_count if info else 0,
                    video_count=info.video_count if info else 0,
                    audio_count=info.audio_count if info else 0,
                    stream_count=info.stream_count if info else 0,
                    archived_post_count=info.archived_post_count if info else 0,
                    subscribers_count=info.subscribers_count if info else 0,
                    favourited_count=info.favourited_count if info else 0,
                    favourites_count=info.favourites_count if info else 0,
                    size=resolved_size.size,
                    display_size=resolved_size.display_size,
                    estimated_size=resolved_size.estimated_size,
                    size_source=resolved_size.size_source,
                    statistics_bucket_date=resolved_size.statistics_bucket_date,
                    location=getattr(info, "location", None) if info else None,
                    website=getattr(info, "website", None) if info else None,
                    sex=getattr(info, "sex", None) if info else None,
                    gender=getattr(info, "gender", None) if info else None,
                    profile_type=getattr(info, "profile_type", None) if info else None,
                    sexual_content=getattr(info, "sexual_content", None) if info else None,
                    partner_sex=getattr(info, "partner_sex", None) if info else None,
                    partner_gender=getattr(info, "partner_gender", None) if info else None,
                    ai_assisted=bool(getattr(info, "ai_assisted", False)) if info else False,
                    verified=bool(getattr(info, "verified", False)) if info else False,
                    promotion=getattr(info, "promotion", False) if info else False,
                    is_active=user.active,
                    is_subscribed=active_subscription,
                    subscription_expires_at=(
                        canonical_subscription[0].expires_at.isoformat()
                        if canonical_subscription
                        and canonical_subscription[0].expires_at is not None
                        else None
                    ),
                    balance=user.balance,
                    spend=user.spend,
                    performer=user.performer,
                    favorite=favourites_service.user_state(session, site_lower, user),
                    watched=bool(user.watched),
                    site=site_lower,
                    join_date=(user.join_date.isoformat() if user.join_date else None),
                    downloaded_at=(
                        user.downloaded_at.isoformat() if user.downloaded_at else None
                    ),
                    first_downloaded_at=(
                        info.first_downloaded_at.isoformat()
                        if info and info.first_downloaded_at
                        else None
                    ),
                    last_checked_at=(
                        user.last_checked_at.isoformat()
                        if user.last_checked_at
                        else None
                    ),
                    created_at=(
                        user.created_at.isoformat() if user.created_at else None
                    ),
                    profile_media_history=profile_media_history,
                    socials=socials,
                )

                return user_data

        user_data = await run_database_call(read_profile_data)
        if user_data is None:
            return DetailedUserResponse(
                success=False,
                error=f"User {user_id} not found on {site}",
            )

        is_refreshing = profile_refreshing or _profile_refresh_in_progress(
            site_lower, user_id
        )
        return DetailedUserResponse(
            success=True,
            user=user_data,
            is_stale=needs_api_refresh,
            is_refreshing=is_refreshing,
            refresh_error=(
                None
                if is_refreshing
                else _profile_refresh_errors.get((site_lower, user_id))
            ),
        )

    except Exception as e:
        logger.exception("Failed to get user profile")
        return DetailedUserResponse(success=False, error=str(e))


async def _search_and_save_user(
    identifier: str, site: str, db_manager: MultiSiteDatabaseManager
) -> DatabaseUserInfo | None:
    """Search for user via site API (username or numeric ID) and save to database.

    Args:
        identifier: Username or user ID to search for
        site: Site name (onlyfans, fansly)
        db_manager: Database manager instance

    Returns:
        DatabaseUserInfo if found and saved, None otherwise
    """
    try:
        site_lower = site.lower()
        site_display = site_title(site_lower)

        ident = identifier.strip()
        lookup_value: str | int
        if ident.isdigit():
            lookup_value = int(ident)
        else:
            lookup_value = ident.lstrip("@")
        lookup = await lookup_site_user(site_lower, lookup_value)
        user = lookup.user

        if not user:
            if lookup.conclusive_missing:
                logger.info(f"User '{identifier}' not found on {site_display}")
            else:
                logger.warning(
                    "Unable to resolve user '%s' on %s through the available routes",
                    identifier,
                    site_display,
                )
            return None

        # Extract user data from API response
        user_id = getattr(user, "id", 0)
        username_val = getattr(user, "username", identifier) or identifier
        name = getattr(user, "name", None) or getattr(user, "displayName", None)
        _bio = (
            getattr(user, "about", None)
            or getattr(user, "bio", None)
            or getattr(user, "rawAbout", None)
        )

        # Get subscription price
        price_val = await get_value(
            user, "subscribePrice", "subscription_price", default=0
        )
        price = float(price_val or 0)

        # Get counts
        post_count = int(
            await get_value(user, "postsCount", "posts_count", default=0) or 0
        )
        media_count = int(
            await get_value(user, "mediasCount", "medias_count", default=0) or 0
        )
        _image_count = int(
            await get_value(user, "photosCount", "photos_count", default=0) or 0
        )
        _video_count = int(
            await get_value(user, "videosCount", "videos_count", default=0) or 0
        )
        sex = await get_value(user, "sex", default=None)
        sex_value: int | None = None
        if sex is not None:
            try:
                sex_value = int(sex)
            except (TypeError, ValueError):
                sex_value = None

        gender = await get_value(user, "gender", default=None)
        gender_value: int | None = None
        if gender is not None:
            try:
                gender_value = int(gender)
            except (TypeError, ValueError):
                gender_value = None

        # Get avatar and header URLs
        avatar_url = await get_value(
            user, "avatar", "avatarUrl", "avatar_url", default=None
        )
        header_url = await get_value(
            user, "header", "headerUrl", "banner", default=None
        )

        # Get subscription status
        is_subscribed = getattr(
            user, "subscribedByData", None
        ) is not None or await get_value(user, "isSubscribed", default=False)

        # Schedule DB sync (wait if we need it immediately)
        observed_aliases = (lookup_value,) if isinstance(lookup_value, str) else ()
        await _sync_site_resolved_profile_user(
            site_lower,
            user,
            observed_aliases=observed_aliases,
        )

        return DatabaseUserInfo(
            id=user_id,
            user_id=user_id,
            username=username_val,
            name=name,
            sex=sex_value,
            gender=gender_value,
            price=price,
            post_count=post_count,
            media_count=media_count,
            avatar_url=avatar_url,
            header_url=header_url,
            is_active=True,
            is_subscribed=bool(is_subscribed),
            site=site_lower,
        )

    except Exception:
        logger.exception("Failed to search and save user")
        return None
        return None
