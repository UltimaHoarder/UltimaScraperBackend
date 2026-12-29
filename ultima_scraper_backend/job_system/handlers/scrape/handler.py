"""Main scrape task handler.

This module contains the main scrape_task_handler function that orchestrates
the scrape process including:
- Content scraping (posts, messages, stories, highlights)
- Subscription fetching and synchronization
- Progress event publishing
"""

from __future__ import annotations

import asyncio
import hashlib
import inspect
import json
import logging
import os
import time
from collections.abc import Mapping, Sequence
from contextlib import aclosing, nullcontext
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import Enum
from typing import Any, Literal, cast

from ultima_scraper_api import ContentType

from ....database.write_executor import serialize_user_write_payload
from ....database.write_queue import (
    DatabaseWriteClient,
    DatabaseWriteOperation,
    stable_command_id,
)
from ....helpers.attributes import bound_method
from ....helpers.errors import UnsupportedObjectError
from ....helpers.json_values import is_dict, is_json_array
from ...events import OperationProgressEvent, publish_event
from ...guest_sessions import (
    get_auth_proxy_url,
    guest_auth_observer,
    is_guest_auth,
    normalize_proxy_url,
    observe_guest_auth,
    resolve_guest_auth,
)
from ...models import Task, TaskResult, TaskRunContext, TaskType
from ...payloads import DownloadTaskPayload, ScrapeTaskPayload
from .content import mask_proxy_url, scrape_content_type, scrape_paid_content_feed
from .covers import open_video_covers
from .events import publish_hook_event
from .subscriptions import handle_get_subscriptions

__all__ = ["scrape_task_handler"]

logger = logging.getLogger(__name__)
DEFAULT_MPS_GUEST_ROUTE_TIMEOUT_SECONDS = 3.0
DEFAULT_MPS_GUEST_LOOKUP_TIMEOUT_SECONDS = 3.5

# A 429 benches only the visitor session that hit it (OnlyFans limits each
# guest session); one more lookup on another session of the same route costs
# no extra route hop.
GUEST_SESSION_ATTEMPTS_PER_ROUTE = 2
MPS_GUEST_ROUTE_MAX_ATTEMPTS = int(
    os.environ.get("ULTIMA_MPS_GUEST_ROUTE_MAX_ATTEMPTS", "3")
)
MPS_GUEST_ROUTE_RETRY_DELAY_SECONDS = float(
    os.environ.get("ULTIMA_MPS_GUEST_ROUTE_RETRY_DELAY_SECONDS", "0.25")
)
# Start one bounded alternate-route hedge after typical sub-second lookups have
# had time to finish. Set the environment value to zero to preserve serial lookup.
MPS_GUEST_LOOKUP_HEDGE_DELAY_SECONDS = max(
    0.0,
    float(os.environ.get("ULTIMA_MPS_GUEST_LOOKUP_HEDGE_DELAY_SECONDS", "1.5")),
)
# Routes that repeatedly time out yield to healthier same-country reserves
# before lookup, or remain available as the final fallback without reserves.
MPS_GUEST_ROUTE_TIMEOUT_DEFER_THRESHOLD = 3
MPS_GUEST_ROUTE_TIMEOUT_DEFER_SECONDS = 30.0
MPS_GUEST_PROXY_AUTH_DEFER_SECONDS = 300.0
# Backward-compatibility alias
MPS_GUEST_LOOKUP_ROUTE_TIMEOUT_SECONDS = DEFAULT_MPS_GUEST_LOOKUP_TIMEOUT_SECONDS


# ULTIMA_MPS_GUEST_PERMIT_BEFORE_TIMEOUT=1: an MPS lookup takes its proxy's
# connection permit before its timeout starts, as it already does its rate
# token. With few proxy connections, queueing for one is not a slow provider.
MPS_GUEST_PERMIT_BEFORE_TIMEOUT = (
    os.environ.get("ULTIMA_MPS_GUEST_PERMIT_BEFORE_TIMEOUT", "").strip() == "1"
)


def _resolve_mps_guest_lookup_timeout(
    context: TaskRunContext | None = None,
    route_proxy_url: str | None = None,
) -> float:
    """Resolve the guest lookup timeout from config settings, or default.

    Checks the proxy's own override, then its group's
    (network.proxy_groups[proxy.group]), then global network.guest_lookup_timeout,
    and defaults to 3.5s.
    """
    if context is not None:
        cfg = getattr(context, "config", None)
        if cfg is None and hasattr(context, "context") and is_dict(context.context):
            cfg = context.context.get("config")
        if cfg is not None and hasattr(cfg, "settings") and hasattr(cfg.settings, "network"):
            from ultima_scraper_api.config import resolve_guest_lookup_timeout

            network = cfg.settings.network
            route_proxy = None
            if route_proxy_url and hasattr(network, "proxies") and network.proxies:
                route_masked = mask_proxy_url(route_proxy_url)
                for p in network.proxies:
                    p_url = getattr(p, "url", None)
                    if p_url == route_proxy_url or (route_masked and mask_proxy_url(p_url) == route_masked):
                        route_proxy = p
                        break
            configured = resolve_guest_lookup_timeout(network, route_proxy)
            if configured is not None:
                return configured

    return DEFAULT_MPS_GUEST_LOOKUP_TIMEOUT_SECONDS


def _resolve_mps_guest_route_timeout(
    context: TaskRunContext | None = None,
) -> float:
    """Resolve the guest route timeout from network.guest_route_timeout, else 3.0s."""
    if context is not None:
        cfg = getattr(context, "config", None)
        if cfg is None and hasattr(context, "context") and is_dict(context.context):
            cfg = context.context.get("config")
        if cfg is not None and hasattr(cfg, "settings") and hasattr(cfg.settings, "network"):
            network = cfg.settings.network
            global_timeout = getattr(network, "guest_route_timeout", None)
            if global_timeout is not None and global_timeout > 0:
                return float(global_timeout)

    return DEFAULT_MPS_GUEST_ROUTE_TIMEOUT_SECONDS


def _proxy_log_label(raw_proxy_url: str | None) -> str:
    """Return a credential-free label for proxy-related log messages."""

    return mask_proxy_url(raw_proxy_url) or "direct"


def _route_telemetry_id(raw_proxy_url: str | None) -> str:
    """Return a stable route label without exposing proxy URL details."""

    normalized_proxy_url = normalize_proxy_url(raw_proxy_url)
    if normalized_proxy_url is None:
        return "direct"
    digest = hashlib.sha256(normalized_proxy_url.encode("utf-8")).hexdigest()[:16]
    return f"route-{digest}"


MPS_GUEST_ROUTE_HEALTH_WINDOW = 32
MPS_GUEST_ROUTE_HEALTH_MIN_SAMPLES = 8
MPS_GUEST_ROUTE_HEALTH_MAX_AGE_SECONDS = 60.0
MPS_GUEST_ROUTE_HEALTH_TIMEOUT_RATIO = 0.5


def _mps_guest_route_state(site_api: Any) -> dict[str, dict[str, Any]]:
    """Get bounded worker-local health observations keyed by opaque route ID."""
    state_attr = "_mps_guest_route_timeout_state"
    state = getattr(site_api, state_attr, None)
    if not is_dict(state):
        state = {}
        setattr(site_api, state_attr, state)
    return cast(dict[str, dict[str, Any]], state)


def _record_mps_guest_route_outcome(
    site_api: Any,
    proxy_url: str | None,
    outcome: str,
) -> None:
    if outcome == "proxy_auth_failure":
        route_state = _mps_guest_route_state(site_api)
        entry = route_state.setdefault(
            _route_telemetry_id(proxy_url),
            {"consecutive_timeouts": 0, "deferred_until": 0.0},
        )
        # Invalid proxy credentials need a longer recovery interval than a
        # transient socket timeout. Reuse existing same-country reserves.
        entry["deferred_until"] = time.monotonic() + MPS_GUEST_PROXY_AUTH_DEFER_SECONDS
        return
    if outcome not in {"found", "not_found", "lookup_timeout", "guest_init_failure"}:
        # Hedge cancellation and unrelated errors provide no timeout evidence.
        return
    route_state = _mps_guest_route_state(site_api)
    route_id = _route_telemetry_id(proxy_url)
    now = time.monotonic()
    entry = route_state.setdefault(route_id, {"consecutive_timeouts": 0, "deferred_until": 0.0})
    failed = outcome in {"lookup_timeout", "guest_init_failure"}
    recent = [(stamp, failure) for stamp, failure in entry.get("recent", [])
              if now - stamp <= MPS_GUEST_ROUTE_HEALTH_MAX_AGE_SECONDS]
    recent.append((now, failed))
    recent = recent[-MPS_GUEST_ROUTE_HEALTH_WINDOW:]
    entry["recent"] = recent
    count = int(entry.get("consecutive_timeouts", 0)) + 1 if failed else 0
    entry["consecutive_timeouts"] = count
    frequent_timeouts = (
        len(recent) >= MPS_GUEST_ROUTE_HEALTH_MIN_SAMPLES
        and sum(failure for _, failure in recent) / len(recent) >= MPS_GUEST_ROUTE_HEALTH_TIMEOUT_RATIO
    )
    if count >= MPS_GUEST_ROUTE_TIMEOUT_DEFER_THRESHOLD or frequent_timeouts:
        entry["deferred_until"] = now + MPS_GUEST_ROUTE_TIMEOUT_DEFER_SECONDS
        if count >= MPS_GUEST_ROUTE_TIMEOUT_DEFER_THRESHOLD:
            entry["consecutive_timeouts"] = 0
    elif not failed:
        # Recover when recent conclusive replies outweigh failures. One miss
        # must not erase evidence of frequent intermittent timeouts.
        entry["deferred_until"] = 0.0


def _mps_guest_route_is_deferred(
    site_api: Any,
    proxy_url: str | None,
    *,
    now: float | None = None,
) -> bool:
    route_state = _mps_guest_route_state(site_api)
    route_id = _route_telemetry_id(proxy_url)
    entry = route_state.get(route_id)
    if entry is None:
        return False

    deferred_until = float(entry.get("deferred_until", 0.0))
    if deferred_until <= (time.monotonic() if now is None else now):
        if deferred_until > 0:
            route_state.pop(route_id, None)
        return False
    return True


def _select_mps_guest_routes(
    site_api: Any,
    routes: list[str | None],
    alternatives: dict[str, list[str]],
) -> list[str | None]:
    """Replace deferred slots once, before any lookup or miss evidence exists.

    Keep direct placement and route count. Reserves are frozen same-country
    candidates; retries use only the chosen routes and retain slot identities.
    """
    selected = routes.copy()
    assigned = {url for url in routes if url is not None}
    for index, url in enumerate(routes):
        if url is None:
            continue
        reserves = alternatives.get(url, [])
        if not reserves or not _mps_guest_route_is_deferred(site_api, url):
            continue
        for raw_reserve in reserves:
            reserve = normalize_proxy_url(raw_reserve)
            if reserve is None or reserve in assigned:
                continue
            if _mps_guest_route_is_deferred(site_api, reserve):
                continue
            selected[index] = reserve
            assigned.add(reserve)
            break
    return selected


def _select_mps_retry_routes(
    site_api: Any,
    configured_routes: list[tuple[int, str | None]],
    failed_routes: list[tuple[int, str | None]],
    definitive_misses: set[int],
    recovery_probed: set[int],
) -> list[tuple[int, str | None]]:
    """Give healthier alternatives one recovery probe before deferred retries.

    Preserve configured route identities and failed candidates. Repeated misses
    remain the same distinct-route evidence, never additional confirmations.
    """
    if not any(_mps_guest_route_is_deferred(site_api, url) for _, url in failed_routes):
        return failed_routes
    failed_indexes = {index for index, _ in failed_routes}
    alternatives: list[tuple[int, str | None]] = []
    for index, url in configured_routes:
        if index in failed_indexes or index in recovery_probed:
            continue
        if _mps_guest_route_is_deferred(site_api, url):
            continue
        # A previously conclusive route gets at most one recovery probe per
        # profile. Untried routes remain eligible without inventing new routes.
        if index in definitive_misses:
            recovery_probed.add(index)
        alternatives.append((index, url))
    return sorted(alternatives + failed_routes,
                  key=lambda route: _mps_guest_route_is_deferred(site_api, route[1]))


MPS_MAX_ROUTE_HOPS = 3
DEFAULT_MPS_GUEST_CONCLUSIVE_NOT_FOUND_THRESHOLD = 3
_raw_mps_conclusive_threshold = os.environ.get(
    "ULTIMA_MPS_GUEST_CONCLUSIVE_NOT_FOUND_THRESHOLD"
)
MPS_GUEST_CONCLUSIVE_NOT_FOUND_THRESHOLD = (
    int(_raw_mps_conclusive_threshold)
    if _raw_mps_conclusive_threshold is not None
    else None
)


def build_guest_proxy_routes(
    *,
    guest_proxy_url: str | None,
    guest_fallback_proxy_urls: list[str],
    guest_direct_route_index: int | None,
) -> list[str | None]:
    """Build the ordered guest lookup routes, using ``None`` for direct."""

    proxy_routes: list[str | None] = []
    for raw_proxy_url in [guest_proxy_url, *guest_fallback_proxy_urls]:
        proxy_url = normalize_proxy_url(raw_proxy_url)
        if proxy_url and proxy_url not in proxy_routes:
            proxy_routes.append(proxy_url)

    if guest_direct_route_index is None:
        return proxy_routes or [None]

    direct_route_index = min(guest_direct_route_index, len(proxy_routes))
    routes: list[str | None] = list(proxy_routes)
    routes.insert(direct_route_index, None)
    return routes


def _content_type_name(content_type: object | None) -> str:
    if isinstance(content_type, Enum):
        return str(content_type.value)
    if content_type is None:
        return "paid_content"
    return str(content_type)


def _coerce_user_id(raw_user_id: object) -> int:
    try:
        return int(str(raw_user_id).strip())
    except (TypeError, ValueError):
        return 0


def _normalize_username(raw_username: object) -> str | None:
    if raw_username is None:
        return None
    username = str(raw_username).strip()
    return username or None


def _resolve_identifier_user_id(
    *,
    user_id: int,
    username: str | None,
) -> int:
    if user_id > 0:
        return user_id
    return _coerce_user_id(username)


def _user_matches_identifier(
    user: Any,
    *,
    user_id: int,
    username: str | None,
) -> bool:
    if user is None:
        return False

    resolved_user_id = _resolve_identifier_user_id(
        user_id=user_id,
        username=username,
    )
    if (
        resolved_user_id > 0
        and _coerce_user_id(getattr(user, "id", 0)) == resolved_user_id
    ):
        return True

    normalized_username = _normalize_username(username)
    if normalized_username is None:
        return resolved_user_id <= 0

    candidate_names: set[str] = set()
    direct_username = _normalize_username(getattr(user, "username", None))
    if direct_username:
        candidate_names.add(direct_username.casefold())

    get_usernames = bound_method(user, "get_usernames")
    if get_usernames is not None:
        aliases: object
        try:
            aliases = get_usernames(ignore_id=True)
        except TypeError:
            aliases = get_usernames()
        except Exception:
            logger.debug("Ignoring a failure in _user_matches_identifier", exc_info=True)
            aliases = []
        if is_json_array(aliases):
            for alias in cast(list[object], aliases):
                normalized_alias = _normalize_username(alias)
                if normalized_alias:
                    candidate_names.add(normalized_alias.casefold())

    return normalized_username.casefold() in candidate_names


def _accepts_keyword(function: Any, keyword: str) -> bool:
    """Whether a site API method names ``keyword`` (a bare ``**kwargs`` does not count)."""
    try:
        parameter = inspect.signature(function).parameters.get(keyword)
    except (TypeError, ValueError):
        return False
    return parameter is not None and parameter.kind is not inspect.Parameter.POSITIONAL_ONLY


async def _try_get_user(
    authed: Any, identifier: int | str, *, refresh: bool = False
) -> Any | None:
    get_user = getattr(authed, "get_user", None)
    if not callable(get_user):
        return None
    kwargs: dict[str, Any] = {}
    if refresh:
        kwargs["refresh"] = True
    # Sites differ in which lookup options they support; pass the ones they take.
    if _accepts_keyword(get_user, "cache"):
        # Task lookups must not accumulate users or freshness timers on the auth.
        kwargs["cache"] = False
    if getattr(authed, "guest", False) and _accepts_keyword(get_user, "strict"):
        # Only authoritative misses may contribute to invalid-user writes.
        kwargs["strict"] = True
        session = authed.auth_session
        manager = getattr(session, "session_manager", None)
        wait_for_recovery = bound_method(manager, "wait_for_route_recovery")
        if wait_for_recovery is not None and manager is not None:
            rate_key_fn = getattr(session, "get_rate_limit_key", session.get_route_key)
            route_key = rate_key_fn()
            if manager.is_route_rate_limited(route_key):
                wait_started = time.monotonic()
                try:
                    await wait_for_recovery(route_key)
                finally:
                    observe_guest_auth("route_rate_limit_wait", wait_started)
    try:
        result = get_user(identifier, **kwargs)
    except TypeError:
        result = get_user(str(identifier), **kwargs)
    if inspect.isawaitable(result):
        return await result
    return result


async def _resolve_user_from_chats(
    authed: Any,
    *,
    user_id: int,
    username: str | None,
    worker_id: str,
) -> Any | None:
    normalized_username = _normalize_username(username)
    iter_chats = bound_method(authed, "iter_chats")
    if iter_chats is not None:  # site contract: iter_chats(query=, limit=)
        lookups: list[tuple[str | None, int | None]] = (
            [(normalized_username, 50)] if normalized_username else []
        )
        lookups.append((None, None))
        for query, limit in lookups:
            try:
                async with aclosing(iter_chats(query=query, limit=limit)) as chats:
                    async for chat in chats:
                        if _user_matches_identifier(
                            chat.user, user_id=user_id, username=normalized_username
                        ):
                            return chat.user
            except Exception as exc:
                logger.debug(
                    "[%s] [scrape_handler] chat lookup failed for user=%s query=%s: %s",
                    worker_id,
                    user_id,
                    query,
                    exc,
                    exc_info=True,
                )
        return None

    search_chats = getattr(authed, "search_chats", None)
    if normalized_username and callable(search_chats):
        try:
            chats_result = search_chats(
                query=normalized_username,
                limit=50,
                offset=0,
            )
            chats = (
                await chats_result
                if inspect.isawaitable(chats_result)
                else chats_result
            )
        except Exception as exc:
            logger.debug(
                "[%s] [scrape_handler] search_chats lookup failed for '%s': %s",
                worker_id,
                normalized_username,
                exc,
                exc_info=True,
            )
        else:
            if is_json_array(chats):
                for chat in cast(list[object], chats):
                    candidate_user = getattr(chat, "user", None)
                    if _user_matches_identifier(
                        candidate_user,
                        user_id=user_id,
                        username=normalized_username,
                    ):
                        return candidate_user

    get_chats = getattr(authed, "get_chats", None)
    if callable(get_chats):
        try:
            chats_result = get_chats(limit=100, offset=0)
            chats = (
                await chats_result
                if inspect.isawaitable(chats_result)
                else chats_result
            )
        except Exception as exc:
            logger.debug(
                "[%s] [scrape_handler] get_chats lookup failed for user=%s username=%s: %s",
                worker_id,
                user_id,
                normalized_username,
                exc,
                exc_info=True,
            )
        else:
            if is_json_array(chats):
                for chat in cast(list[object], chats):
                    candidate_user = getattr(chat, "user", None)
                    if _user_matches_identifier(
                        candidate_user,
                        user_id=user_id,
                        username=normalized_username,
                    ):
                        return candidate_user

    return None


async def _resolve_scrape_user(
    authed: Any,
    *,
    user_id: int,
    username: str | None,
    worker_id: str,
) -> Any | None:
    normalized_username = _normalize_username(username)
    resolved_user_id = _resolve_identifier_user_id(
        user_id=user_id,
        username=normalized_username,
    )
    username_repeats_explicit_id = user_id > 0 and normalized_username == str(
        resolved_user_id
    )
    find_user = getattr(authed, "find_user", None)

    if resolved_user_id > 0 and callable(find_user):
        try:
            candidate = find_user(resolved_user_id)
        except Exception as exc:
            logger.debug(
                "[%s] [scrape_handler] find_user(%s) failed: %s",
                worker_id,
                resolved_user_id,
                exc,
                exc_info=True,
            )
        else:
            if _user_matches_identifier(
                candidate,
                user_id=resolved_user_id,
                username=normalized_username,
            ):
                return candidate

    if resolved_user_id > 0:
        candidate = await _try_get_user(authed, str(resolved_user_id))
        if _user_matches_identifier(
            candidate,
            user_id=resolved_user_id,
            username=normalized_username,
        ):
            return candidate

        # MPS supplies the numeric ID in both fields because Task requires a
        # display username. Once the authoritative ID lookup returns no user,
        # retrying the same value as a username and then scanning chats cannot
        # improve the result. Guest chat endpoints can also block for many
        # seconds, turning a definitive not-found response into a route timeout.
        if username_repeats_explicit_id:
            return None

    if normalized_username:
        candidate = await _try_get_user(authed, normalized_username)
        if _user_matches_identifier(
            candidate,
            user_id=resolved_user_id,
            username=normalized_username,
        ):
            return candidate

    return await _resolve_user_from_chats(
        authed,
        user_id=resolved_user_id,
        username=normalized_username,
        worker_id=worker_id,
    )


def _release_paid_content_working_set(authed: Any) -> None:
    """Release paid-feed objects once result rows and download tasks exist."""
    paid_items = authed.paid_content
    author_ids: set[int] = set()
    for item in paid_items:
        author_id = _coerce_user_id(item.get_author().id)
        if author_id > 0:
            author_ids.add(author_id)
    paid_items.clear()

    for author_id in author_ids:
        authed.release_user(author_id)

    authed.cache.paid_content.deactivate()


async def _fetch_profile_socials(
    user: Any,
    site_api: Any,
    *,
    authed: Any,
    user_id: int,
    uses_guest_auth: bool,
    guest_proxy_routes: list[str | None],
    worker_id: str,
) -> list[dict[str, Any]]:
    """Fetch social links for a profile, failing over across guest proxy routes if needed."""
    from ....database.helpers.user_sync import fetch_socials

    if not uses_guest_auth or site_api is None:
        return await fetch_socials(user)

    socials_route = getattr(getattr(site_api, "api_routes", None), "socials", None)
    socials_url = socials_route(user_id) if callable(socials_route) else None
    if not socials_url:
        return await fetch_socials(user)

    failed_route_urls: set[str | None] = set()
    current_proxy = get_auth_proxy_url(authed)
    normalized_current = normalize_proxy_url(current_proxy)

    # Attempt 1: Try with primary route/session
    primary_requester = bound_method(user, "get_requester")
    primary_session = (
        primary_requester()
        if primary_requester is not None
        else getattr(authed, "auth_session", None)
    )

    if primary_session is not None and hasattr(primary_session, "json_request"):
        try:
            res = await primary_session.json_request(socials_url)
            if is_json_array(res):
                return [item for item in res if is_dict(item)]
            logger.warning(
                "[%s] [scrape_handler] Primary route %s failed to get socials for user %s (%s); trying fallback routes",
                worker_id,
                _proxy_log_label(current_proxy),
                user_id,
                res.get("error") if is_dict(res) else res,
            )
            failed_route_urls.add(normalized_current)
        except Exception as exc:
            logger.warning(
                "[%s] [scrape_handler] Primary route %s error getting socials for user %s: %s; trying fallback routes",
                worker_id,
                _proxy_log_label(current_proxy),
                user_id,
                exc,
                exc_info=True,
            )
            failed_route_urls.add(normalized_current)
    else:
        failed_route_urls.add(normalized_current)

    # Attempt 2+: Fail over across assigned fallback routes
    for fallback_proxy_url in guest_proxy_routes:
        normalized_fallback = normalize_proxy_url(fallback_proxy_url)
        if normalized_fallback in failed_route_urls:
            continue
        try:
            fallback_authed = await resolve_guest_auth(
                site_api,
                proxy_url=fallback_proxy_url,
                worker_id=worker_id,
            )
            if fallback_authed is None:
                failed_route_urls.add(normalized_fallback)
                continue
            fallback_session = getattr(fallback_authed, "auth_session", None)
            if fallback_session is None or not hasattr(fallback_session, "json_request"):
                failed_route_urls.add(normalized_fallback)
                continue
            res = await fallback_session.json_request(socials_url)
            if is_json_array(res):
                logger.info(
                    "[%s] [scrape_handler] Successfully retrieved socials for user %s via fallback route %s",
                    worker_id,
                    user_id,
                    _proxy_log_label(fallback_proxy_url),
                )
                return [item for item in res if is_dict(item)]
            failed_route_urls.add(normalized_fallback)
        except Exception as exc:
            logger.debug(
                "[%s] [scrape_handler] Fallback route %s failed socials for user %s: %s",
                worker_id,
                _proxy_log_label(fallback_proxy_url),
                user_id,
                exc,
                exc_info=True,
            )
            failed_route_urls.add(normalized_fallback)

    logger.warning(
        "[%s] [scrape_handler] Could not retrieve socials for user %s across all available guest routes",
        worker_id,
        user_id,
    )
    return []


def _prepare_profile_completion(context: TaskRunContext, result: TaskResult) -> None:
    callback = context.context.get("prepare_profile_completion")
    if callable(callback):
        callback(result)


def _scrape_success_result(
    *,
    user_id: int,
    content_type_str: str,
    auth_username: object,
    items_scraped: int,
    items_saved: int,
    media_urls: Sequence[Mapping[str, Any]] | None,
    auth_id: int | None,
    username_str: str,
    media_selection: dict[str, Any] | None,
    resolved_route_url: str | None,
    task_proxy_routes: list[str | None],
    resolved_route_index: int | None,
    worker_id: str,
    scrape_errors: list[str],
) -> TaskResult:
    message = (
        f"Scraped {user_id} ({content_type_str}) as {auth_username}: "
        f"scraped={items_scraped}, saved={items_saved}"
    )

    # Store only the fields the download handler actually reads
    # (media_id, url, content_id) to avoid bloating Redis with
    # full signed CDN URLs, DRM keys, and other metadata that can
    # reach 5 MB+ per task.
    slim_media_urls: list[dict[str, str | int]] = [
        {
            k: v
            for k, v in (
                ("media_id", entry.get("media_id")),
                ("url", entry.get("url")),
                ("content_id", entry.get("content_id")),
            )
            if v is not None
        }
        for entry in (media_urls or [])
        if entry.get("media_id") is not None
    ]

    return TaskResult(
        success=True,
        message=message,
        output={
            "user_id": user_id,
            "auth_id": auth_id,
            "username": username_str,
            "content_type": content_type_str,
            "items_scraped": items_scraped,
            "items_saved": items_saved,
            "items_total": items_scraped,
            "media_urls": slim_media_urls,
            "media_selection": media_selection,
            "proxy_url": resolved_route_url,
            "proxy_routes": task_proxy_routes,
            "proxy_hop_used": resolved_route_index,
        },
        metrics={
            "items_scraped": items_scraped,
            "items_saved": items_saved,
            "items_processed": items_scraped,
            "items_total": items_scraped,
            "total_items": items_scraped,
            "worker_id": worker_id,
            "proxy_url": resolved_route_url,
            "proxy_routes": task_proxy_routes,
            "proxy_hop_used": resolved_route_index,
        },
        errors=scrape_errors,
    )


async def _mark_user_invalid(
    *,
    task: Task,
    context: TaskRunContext,
    user_id: int,
    reason: str = "not_found",
) -> None:
    site_key = (task.site_name or context.site or "").lower()
    if not site_key:
        raise RuntimeError("Cannot persist an invalid user without a site")
    if context.database_writes is None:
        raise RuntimeError("Database writer is unavailable")
    checked_at = datetime.now(UTC).isoformat()
    release_fetch_capacity = context.context.get("release_fetch_capacity")
    if callable(release_fetch_capacity):
        release_fetch_capacity()
    await context.database_writes.submit(
        DatabaseWriteOperation.UPSERT_INVALID_USER,
        {
            "user_id": int(user_id),
            "reason": reason,
            "checked_at": checked_at,
        },
        site=site_key,
        command_id=stable_command_id(
            # An expired attempt must replay the first committed check. New
            # tasks have different IDs and still persist a fresh checked_at.
            "invalid-user-v3",
            task.task_id,
            site_key,
            user_id,
            reason,
        ),
    )


@dataclass
class _ScrapeRun:
    """The values one scrape task's phases share.

    ``auth_id``, ``authed`` and the resolved route change while the task
    resolves its account and target user; the rest is fixed at the start.
    """

    task: Task
    context: TaskRunContext
    database_writes: DatabaseWriteClient
    payload: Any
    site_key: str
    site_api: Any
    worker_id: str
    user_id: int
    content_type: Any
    max_items: Any
    uses_guest_auth: bool
    guest_proxy_routes: list[str | None]
    track_invalid_user: bool
    auth_id: int | None = None
    authed: Any | None = None
    resolved_route_url: str | None = None
    resolved_route_index: int | None = None

    def task_proxy_routes(self) -> list[str | None]:
        return (
            self.guest_proxy_routes
            if self.uses_guest_auth
            else ([self.resolved_route_url] if self.resolved_route_url is not None else [])
        )

    def route_fields(self, task_proxy_routes: list[str | None]) -> dict[str, Any]:
        return {
            "proxy_url": self.resolved_route_url,
            "proxy_routes": task_proxy_routes,
            "proxy_hop_used": self.resolved_route_index,
        }

    async def publish_progress(
        self,
        *,
        username: str,
        content_type_str: str,
        status: Literal["started", "completed", "failed"],
        items_scraped: int,
        items_saved: int,
        total_items: int | None,
        description: str,
    ) -> None:
        event = OperationProgressEvent(
            event="scrape_progress",
            job_id=self.context.job.job_id,
            task_id=self.task.task_id,
            username=username,
            user_id=self.user_id,
            content_type=content_type_str,
            status=status,
            items_scraped=items_scraped,
            items_saved=items_saved,
            total_items=total_items,
            worker_id=self.worker_id,
        )
        await publish_hook_event(self.context.storage, publish_event(event), description)

    async def persist_result(self, result: TaskResult) -> None:
        self.task.result = result
        await self.context.storage.persist_task(job_id=self.context.job.job_id, task=self.task)


def _guest_route_plan(payload: Any, uses_guest_auth: bool) -> list[str | None]:
    """The proxy routes a guest-auth task tries, in order."""
    guest_proxy_url = (
        normalize_proxy_url(payload.guest_proxy_url)
        if isinstance(payload, ScrapeTaskPayload)
        else None
    )
    guest_fallback_proxy_urls = (
        [
            normalized
            for raw_fallback in getattr(payload, "guest_fallback_proxy_urls", [])
            or []
            if (normalized := normalize_proxy_url(raw_fallback))
            and normalized != guest_proxy_url
        ]
        if isinstance(payload, ScrapeTaskPayload)
        else []
    )
    guest_direct_route_index = (
        payload.guest_direct_route_index
        if isinstance(payload, ScrapeTaskPayload)
        else None
    )
    return (
        build_guest_proxy_routes(
            guest_proxy_url=guest_proxy_url,
            guest_fallback_proxy_urls=guest_fallback_proxy_urls,
            guest_direct_route_index=guest_direct_route_index,
        )
        if uses_guest_auth
        else []
    )


async def _resolve_paid_feed_guest_auth(run: _ScrapeRun) -> TaskResult | None:
    """A paid feed's guest account from the first route that initializes."""
    for route_index, route_proxy_url in enumerate(run.guest_proxy_routes):
        try:
            run.authed = await asyncio.wait_for(
                resolve_guest_auth(
                    run.site_api,
                    proxy_url=route_proxy_url,
                    worker_id=run.worker_id,
                ),
                timeout=_resolve_mps_guest_route_timeout(run.context),
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "[%s] [scrape_handler] Guest route %s failed to initialize for paid feed (%s)",
                run.worker_id,
                _proxy_log_label(route_proxy_url),
                type(exc).__name__,
            )
            run.authed = None
        if run.authed is not None:
            run.resolved_route_url = route_proxy_url
            run.resolved_route_index = route_index
            return None
    error_msg = (
        "Failed to initialize guest auth for scrape task across "
        f"{len(run.guest_proxy_routes)} proxy route(s)"
    )
    logger.error(f"[{run.worker_id}] [scrape_handler] {error_msg}")
    return TaskResult(
        success=False,
        message=error_msg,
        errors=[error_msg],
        output={
            "proxy_url": None,
            "proxy_routes": run.guest_proxy_routes,
            "proxy_hop_used": None,
        },
        metrics={
            "proxy_url": None,
            "proxy_routes": run.guest_proxy_routes,
            "proxy_hop_used": None,
        },
    )


async def _resolve_task_auth(run: _ScrapeRun) -> TaskResult | None:
    """The task's own account, by its canonical users.id."""
    task, context, worker_id = run.task, run.context, run.worker_id
    auth_id = run.auth_id
    if auth_id is None:
        error_msg = "SCRAPE tasks require auth_id (preflight should fan out per-auth tasks)."
        logger.error(f"[{worker_id}] [scrape_handler] {error_msg}")
        return TaskResult(success=False, message=error_msg, errors=[error_msg])

    raw_auth_id = auth_id
    normalized_auth_id = auth_id
    if context.db_managers is not None:
        try:
            db_manager = context.db_managers.get(task.site_name.lower())
            if db_manager is not None:
                auth_record = await asyncio.to_thread(
                    db_manager.get_user_auth, auth_id
                )
                if auth_record and auth_record.user_id:
                    normalized_auth_id = int(auth_record.user_id)
                    if normalized_auth_id != raw_auth_id:
                        logger.info(
                            f"[{worker_id}] [scrape_handler] Normalized auth_id "
                            f"{raw_auth_id} -> {normalized_auth_id} for site {task.site_name}"
                        )
        except Exception as auth_resolve_exc:
            logger.warning(
                f"[{worker_id}] [scrape_handler] Failed auth_id normalization "
                f"for {auth_id}: {auth_resolve_exc}",
                exc_info=True,
            )

    # Canonical auth_id on tasks should be users.id for DB writes/reads.
    run.auth_id = normalized_auth_id
    task.auth_id = normalized_auth_id

    lookup_auth_ids: list[int] = []
    for candidate_auth_id in (raw_auth_id, normalized_auth_id):
        if candidate_auth_id not in lookup_auth_ids:
            lookup_auth_ids.append(candidate_auth_id)

    for lookup_auth_id in lookup_auth_ids:
        run.authed = run.site_api.find_auth(lookup_auth_id)
        if run.authed:
            break
    if not run.authed:
        error_msg = f"Auth ID {run.auth_id} not found"
        logger.error(f"[{worker_id}] [scrape_handler] {error_msg}")
        return TaskResult(success=False, message=error_msg, errors=[error_msg])
    run.resolved_route_url = get_auth_proxy_url(run.authed)
    run.resolved_route_index = 0 if run.resolved_route_url is not None else None
    return None


async def _run_paid_content_feed(run: _ScrapeRun) -> TaskResult:
    task, context, worker_id = run.task, run.context, run.worker_id
    payload, authed, auth_id = run.payload, run.authed, run.auth_id
    if authed is None:
        raise RuntimeError("Paid feed scrape has no account")
    max_items = run.max_items
    task_proxy_routes = run.task_proxy_routes()
    username_str = (
        payload.paid_content_performer
        or f"paid-feed:{getattr(authed, 'username', auth_id or 'unknown')}"
    )
    content_type_str = "paid_content"
    expected_total_hint = max_items if max_items and max_items > 0 else None

    await run.publish_progress(
        username=username_str,
        content_type_str=content_type_str,
        status="started",
        items_scraped=0,
        items_saved=0,
        total_items=expected_total_hint,
        description="started scrape_progress event",
    )
    await run.persist_result(
        TaskResult(
            success=True,
            message="Scrape started",
            metrics={
                "items_processed": 0,
                "items_total": expected_total_hint or 0,
                "items_scraped": 0,
                "total_items": expected_total_hint or 0,
                "items_saved": 0,
                **run.route_fields(task_proxy_routes),
            },
            output=run.route_fields(task_proxy_routes),
            errors=[],
        )
    )

    try:

        async def persist_scrape_progress_update(
            completed_pages: int, total_pages: int, items_so_far: int
        ) -> None:
            items_scraped_metric = max(0, int(items_so_far))
            items_total_metric = max(
                items_scraped_metric,
                int(expected_total_hint or 0),
            )
            await run.persist_result(
                TaskResult(
                    success=True,
                    message=(
                        f"Scrape in progress: {items_scraped_metric}/{items_total_metric}"
                        if items_total_metric > 0
                        else f"Scrape in progress: {items_scraped_metric}"
                    ),
                    metrics={
                        "items_processed": items_scraped_metric,
                        "items_total": items_total_metric,
                        "items_scraped": items_scraped_metric,
                        "total_items": items_total_metric,
                        "items_saved": (
                            int((task.result.metrics or {}).get("items_saved", 0))
                            if task.result
                            else 0
                        ),
                        **run.route_fields(task_proxy_routes),
                    },
                    output=run.route_fields(task_proxy_routes),
                    errors=[],
                )
            )

        async def persist_save_progress_update(
            processed: int, total: int, saved: int
        ) -> None:
            items_scraped_metric = max(0, int(total))
            items_saved_metric = max(0, int(saved))
            items_total_metric = max(items_scraped_metric, items_saved_metric)
            await run.persist_result(
                TaskResult(
                    success=True,
                    message=(
                        f"Save in progress: {items_saved_metric}/{items_total_metric}"
                        if items_total_metric > 0
                        else f"Save in progress: {items_saved_metric}"
                    ),
                    metrics={
                        "items_processed": items_saved_metric,
                        "items_total": items_total_metric,
                        "items_scraped": items_scraped_metric,
                        "total_items": items_total_metric,
                        "items_saved": items_saved_metric,
                        **run.route_fields(task_proxy_routes),
                    },
                    output=run.route_fields(task_proxy_routes),
                    errors=[],
                )
            )

        from uuid import uuid4

        media_selection: dict[str, Any] = {
            "selection_id": uuid4().hex,
            "job_id": context.job.job_id,
            "task_id": task.task_id,
            "site": run.site_key,
            "auth_id": auth_id,
        }
        if getattr(task.payload, "record_media_access", False):
            media_selection["record_access"] = True
        async with open_video_covers(
            context, task, authed, route_url=run.resolved_route_url
        ) as covers:
            (
                items_fetched,
                items_scraped,
                items_saved,
                scrape_errors,
                _media_urls,
                _download_targets,
            ) = await scrape_paid_content_feed(
                authed,
                max_items=max_items,
                performer_filter=payload.paid_content_performer,
                paid_content_types=payload.paid_content_types,
                auth_user_id=auth_id,
                worker_id=worker_id,
                job_id=context.job.job_id,
                rescrape_existing=(
                    bool(payload.rescrape_existing)
                    if isinstance(payload, ScrapeTaskPayload)
                    else True
                ),
                database_writes=run.database_writes,
                site=run.site_key,
                media_selection=media_selection,
                on_scrape_progress=persist_scrape_progress_update,
                on_save_progress=persist_save_progress_update,
                covers=covers,
            )

        new_tasks: list[Task] = []
        if payload.download_media:
            new_tasks.append(Task(
                site_name=task.site_name,
                user_id=int(authed.id),
                user_username=username_str,
                content_type=None,
                task_type=TaskType.DOWNLOAD,
                payload=DownloadTaskPayload(
                    paid_content_feed=True,
                    user_username=username_str,
                    ignore_space_requirements=bool(payload.ignore_space_requirements),
                ),
                auth_id=auth_id,
                depends_on=[task.task_id],
            ))

        await run.publish_progress(
            username=username_str,
            content_type_str=content_type_str,
            status="completed",
            items_scraped=items_scraped,
            items_saved=items_saved,
            total_items=items_scraped,
            description="completed scrape_progress event",
        )

        return TaskResult(
            success=True,
            message=(
                f"Scraped paid content feed as {getattr(authed, 'username', 'unknown')}: "
                f"fetched={items_fetched}, scraped={items_scraped}, saved={items_saved}"
            ),
            output={
                "user_id": run.user_id,
                "auth_id": auth_id,
                "username": username_str,
                "content_type": content_type_str,
                "items_fetched": items_fetched,
                "items_scraped": items_scraped,
                "items_saved": items_saved,
                "media_selection": media_selection,
                "error_count": media_selection["error_count"],
                **run.route_fields(task_proxy_routes),
            },
            metrics={
                "items_fetched": items_fetched,
                "items_scraped": items_scraped,
                "items_saved": items_saved,
                **run.route_fields(task_proxy_routes),
            },
            errors=scrape_errors,
            new_tasks=new_tasks,
        )
    except Exception as exc:
        logger.warning(
            f"[{worker_id}] [scrape_handler] Paid feed scrape failed: {exc}"
        )
        await run.publish_progress(
            username=username_str,
            content_type_str=content_type_str,
            status="failed",
            items_scraped=0,
            items_saved=0,
            total_items=0,
            description="failed scrape_progress event",
        )
        raise
    finally:
        if not callable(getattr(authed, "iter_paid_content", None)):
            _release_paid_content_working_set(authed)


@dataclass
class _GuestLookupOutcome:
    """What the guest-route search for a task's user found, and what failed."""

    user: Any | None = None
    authed: Any | None = None
    resolved_route_url: str | None = None
    resolved_route_index: int | None = None
    guest_route_init_failures: int = 0
    guest_lookup_failures: int = 0
    guest_lookup_routes: set[int] = field(default_factory=set[int])
    definitive_not_found_routes: set[int] = field(default_factory=set[int])


@dataclass
class _RouteAttempt:
    """One route's lookup state; the caller's finally block reads it even
    when the lookup raises."""

    route_authed: Any | None = None
    route_user: Any | None = None
    lookup_started: float | None = None
    lookup_outcome: str = "guest_init_failure"
    propagate_cancellation: bool = False


class _GuestRouteLookup:
    """Find a task's user through its guest proxy routes, with MPS hedging and retries."""

    def __init__(
        self, run: _ScrapeRun, normalized_task_username: str | None, is_mps_lookup: bool
    ) -> None:
        self.run = run
        self.site_api = run.site_api
        self.context = run.context
        self.worker_id = run.worker_id
        self.user_id = run.user_id
        self.normalized_task_username = normalized_task_username
        self.is_mps_lookup = is_mps_lookup
        self.record_route_timing = run.context.context.get("record_route_timing")
        self.record_route_observation = run.context.context.get("record_route_observation")
        self.record_handler_timing = run.context.context.get("record_handler_timing")
        self.outcome = _GuestLookupOutcome()

    def finish_route_timing(
        self,
        started: float,
        route_proxy_url: str | None,
        *,
        guest_init_ms: float,
        lookup_ms: float,
        lookup_observed: bool,
        lookup_outcome: str,
    ) -> None:
        route_active_ms = max(0.0, (time.monotonic() - started) * 1000.0)
        if callable(self.record_route_timing):
            self.record_route_timing(route_active_ms)
        if callable(self.record_route_observation):
            self.record_route_observation(
                _route_telemetry_id(route_proxy_url),
                route_active_ms,
                guest_init_ms,
                lookup_ms,
                lookup_observed,
                lookup_outcome,
            )

    def finish_handler_timing(self, name: str, started: float) -> float:
        duration_ms = max(0.0, (time.monotonic() - started) * 1000.0)
        if callable(self.record_handler_timing):
            self.record_handler_timing(name, duration_ms)
        return duration_ms

    def _user_label(self) -> int | str | None:
        return self.user_id or self.normalized_task_username

    async def run_guest_route(
        self,
        route_index: int,
        route_proxy_url: str | None,
        *,
        attempt: int,
        internal_cancel_event: asyncio.Event | None = None,
        lookup_started_event: asyncio.Event | None = None,
        selection_role: str = "fallback",
    ) -> dict[str, Any]:
        site_api, context, worker_id = self.site_api, self.context, self.worker_id
        is_mps_lookup = self.is_mps_lookup
        record_selection = context.context.get("record_route_selection")
        if is_mps_lookup and callable(record_selection):
            record_selection(_route_telemetry_id(route_proxy_url), selection_role,
                             _mps_guest_route_is_deferred(site_api, route_proxy_url), attempt > 0)
        route_timing_started = time.monotonic()
        route_guest_init_ms = 0.0
        route_lookup_ms = 0.0
        route_lookup_observed = False
        state = _RouteAttempt()

        auth_observer_token = guest_auth_observer.set(self.record_handler_timing)
        init_started = time.monotonic()
        try:
            resolve_auth = resolve_guest_auth(
                site_api,
                proxy_url=route_proxy_url,
                worker_id=worker_id,
            )
            if is_mps_lookup:
                state.route_authed = await asyncio.wait_for(
                    resolve_auth,
                    timeout=_resolve_mps_guest_route_timeout(context),
                )
            else:
                state.route_authed = await resolve_auth
        except asyncio.CancelledError:
            route_guest_init_ms = self.finish_handler_timing("guest_init", init_started)
            state.lookup_outcome = "guest_init_cancelled"
            state.propagate_cancellation = not (
                internal_cancel_event is not None
                and internal_cancel_event.is_set()
            )
        except Exception as exc:  # noqa: BLE001
            route_guest_init_ms = self.finish_handler_timing("guest_init", init_started)
            state.lookup_outcome = "guest_init_failure"
            observe_guest_auth("route_init_timeout" if isinstance(exc, TimeoutError) else "route_init_error")
            logger.warning(
                "[%s] [scrape_handler] Guest route %s failed to initialize "
                "for user %s (%s)",
                worker_id,
                _proxy_log_label(route_proxy_url),
                self._user_label(),
                type(exc).__name__,
            )
        else:
            route_guest_init_ms = self.finish_handler_timing("guest_init", init_started)
            if state.route_authed is None:
                state.lookup_outcome = "guest_init_failure"
            else:
                self.outcome.guest_lookup_routes.add(route_index)
                route_lookup_observed = True
                if lookup_started_event is not None:
                    lookup_started_event.set()
                await self._lookup_on_route(
                    state,
                    route_proxy_url,
                    internal_cancel_event=internal_cancel_event,
                )
        finally:
            guest_auth_observer.reset(auth_observer_token)
            if state.lookup_started is not None:
                route_lookup_ms = self.finish_handler_timing(
                    "initial_lookup", state.lookup_started
                )
            if is_mps_lookup:
                _record_mps_guest_route_outcome(site_api, route_proxy_url, state.lookup_outcome)
            self.finish_route_timing(
                route_timing_started,
                route_proxy_url,
                guest_init_ms=route_guest_init_ms,
                lookup_ms=route_lookup_ms,
                lookup_observed=route_lookup_observed,
                lookup_outcome=state.lookup_outcome,
            )

        if state.propagate_cancellation:
            raise asyncio.CancelledError
        return {
            "route_index": route_index,
            "route_proxy_url": route_proxy_url,
            "route_authed": state.route_authed,
            "route_user": state.route_user,
            "status": state.lookup_outcome,
            "completed_at": time.monotonic(),
        }

    async def _lookup_on_route(
        self,
        state: _RouteAttempt,
        route_proxy_url: str | None,
        *,
        internal_cancel_event: asyncio.Event | None,
    ) -> None:
        """Look the user up on one initialized route, retrying a rate-limited
        MPS session once on another session of the route. Results land on
        ``state`` as they happen."""
        site_api, context, worker_id = self.site_api, self.context, self.worker_id
        is_mps_lookup = self.is_mps_lookup
        lookup_timeout: float | None = None
        for session_attempt in range(GUEST_SESSION_ATTEMPTS_PER_ROUTE):
            retry_session = False
            lookup = _resolve_scrape_user(
                state.route_authed,
                user_id=self.user_id,
                username=self.normalized_task_username,
                worker_id=worker_id,
            )
            try:
                if is_mps_lookup:
                    # Wait for the route's request budget before the
                    # provider timeout starts; the lookup's first
                    # request then uses the token taken here.
                    route_session = getattr(state.route_authed, "auth_session", None)
                    prepay = bound_method(route_session, "prepay_route_rate")
                    prepaid = None
                    if prepay is not None:
                        prepay_started = time.monotonic()
                        try:
                            prepaid = await prepay()
                        except BaseException:
                            lookup.close()  # Never started; no request was sent.
                            raise
                        # Time queued for the route's request budget,
                        # reported under guest_auth_stats.
                        self.finish_handler_timing(
                            "guest_auth_route_rate_wait", prepay_started
                        )
                    state.lookup_started = time.monotonic()
                    lookup_timeout = _resolve_mps_guest_lookup_timeout(
                        context, route_proxy_url
                    )
                    hold_permit = (
                        bound_method(route_session, "hold_route_permit")
                        if MPS_GUEST_PERMIT_BEFORE_TIMEOUT
                        else None
                    )
                    try:
                        permit_started = time.monotonic()
                        async with (
                            hold_permit() if hold_permit is not None
                            else nullcontext()
                        ):
                            if hold_permit is not None:
                                # Queued for a connection of the
                                # proxy's shared budget.
                                self.finish_handler_timing(
                                    "guest_auth_route_permit_wait",
                                    permit_started,
                                )
                            state.lookup_started = time.monotonic()
                            state.route_user = await asyncio.wait_for(
                                lookup,
                                timeout=lookup_timeout,
                            )
                    finally:
                        if prepaid is not None and route_session is not None:
                            route_session.release_prepaid_route_rate(prepaid)
                else:
                    state.lookup_started = time.monotonic()
                    state.route_user = await lookup
                state.lookup_outcome = "found" if state.route_user else "not_found"
            except TimeoutError:
                state.lookup_outcome = "lookup_timeout"
                logger.warning(
                    "[%s] [scrape_handler] Guest lookup for user %s timed out "
                    "after %.1fs via %s",
                    worker_id,
                    self._user_label(),
                    lookup_timeout,
                    _proxy_log_label(route_proxy_url),
                )
            except asyncio.CancelledError:
                state.lookup_outcome = "lookup_cancelled"
                state.propagate_cancellation = not (
                    internal_cancel_event is not None
                    and internal_cancel_event.is_set()
                )
            except Exception as exc:  # noqa: BLE001
                state.lookup_outcome = "lookup_error"
                retry_session = self._note_lookup_error(
                    exc, route_proxy_url, session_attempt
                )
            if not retry_session:
                break
            try:
                next_authed = await asyncio.wait_for(
                    resolve_guest_auth(
                        site_api,
                        proxy_url=route_proxy_url,
                        worker_id=worker_id,
                    ),
                    timeout=_resolve_mps_guest_route_timeout(context),
                )
            except asyncio.CancelledError:
                state.lookup_outcome = "lookup_cancelled"
                state.propagate_cancellation = not (
                    internal_cancel_event is not None
                    and internal_cancel_event.is_set()
                )
                break
            except Exception:  # noqa: BLE001 - keep the first failure
                break
            if next_authed is None or next_authed is state.route_authed:
                break
            state.route_authed = next_authed
            observe_guest_auth("session_retry_after_429")

    def _note_lookup_error(
        self, exc: Exception, route_proxy_url: str | None, session_attempt: int
    ) -> bool:
        """Record a failed lookup; True when another session of the route should retry."""
        if self.is_mps_lookup and getattr(exc, "proxy_code", None) == 407:
            _record_mps_guest_route_outcome(
                self.site_api, route_proxy_url, "proxy_auth_failure"
            )
            observe_guest_auth("proxy_auth_failure")
        code = getattr(exc, "code", None)
        if isinstance(code, int):
            bucket = (
                str(code)
                if code in {0, 400, 401, 403, 404, 429, 500, 502, 503, 504}
                else "other"
            )
            observe_guest_auth(f"lookup_error_code_{bucket}")
        retry_session = (
            self.is_mps_lookup
            and getattr(exc, "code", None) == 429
            and session_attempt + 1 < GUEST_SESSION_ATTEMPTS_PER_ROUTE
            and getattr(self.site_api, "_guest_session_pool", None) is not None
        )
        if retry_session:
            # The session manager benched that visitor session;
            # this route's other sessions keep their own windows.
            logger.debug(
                "[%s] [scrape_handler] Guest session rate-limited for user %s "
                "via %s; retrying on another session of the route",
                self.worker_id,
                self._user_label(),
                _proxy_log_label(route_proxy_url),
            )
        else:
            logger.warning(
                "[%s] [scrape_handler] Guest lookup for user %s failed via "
                "%s (%s)",
                self.worker_id,
                self._user_label(),
                _proxy_log_label(route_proxy_url),
                type(exc).__name__,
            )
        return retry_session

    async def run_hedged_guest_routes(
        self,
        primary: tuple[int, str | None],
        alternate: tuple[int, str | None],
        primary_role: str,
        *,
        attempt: int,
    ) -> tuple[list[dict[str, Any]], bool]:
        primary_cancel = asyncio.Event()
        alternate_cancel = asyncio.Event()
        alternate_started = asyncio.Event()
        primary_lookup_started = asyncio.Event()
        primary_task = asyncio.create_task(
            self.run_guest_route(
                *primary,
                attempt=attempt,
                selection_role=primary_role,
                internal_cancel_event=primary_cancel,
                lookup_started_event=primary_lookup_started,
            )
        )

        async def start_alternate_after_delay() -> dict[str, Any] | None:
            await primary_lookup_started.wait()
            await asyncio.sleep(MPS_GUEST_LOOKUP_HEDGE_DELAY_SECONDS)
            if primary_task.done():
                return None
            alternate_started.set()
            if callable(self.record_handler_timing):
                self.record_handler_timing("fallback_retry", 0.0)
            logger.debug(
                "[%s] [scrape_handler] Starting delayed guest lookup hedge "
                "for user %s via route %s (%s)",
                self.worker_id,
                self._user_label(),
                alternate[0],
                _proxy_log_label(alternate[1]),
            )
            return await self.run_guest_route(
                *alternate,
                attempt=attempt,
                selection_role="hedge",
                internal_cancel_event=alternate_cancel,
            )

        alternate_task = asyncio.create_task(start_alternate_after_delay())
        pending: set[asyncio.Task[Any]] = {primary_task, alternate_task}
        results: list[dict[str, Any]] = []
        try:
            while pending:
                done, pending = await asyncio.wait(
                    pending,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for completed_task in done:
                    try:
                        result = completed_task.result()
                    except asyncio.CancelledError:
                        continue
                    if result is not None:
                        results.append(result)

                if primary_task in done and not alternate_started.is_set():
                    if not alternate_task.done():
                        alternate_task.cancel()
                        await asyncio.gather(
                            alternate_task,
                            return_exceptions=True,
                        )
                    break

                if any(result["status"] == "found" for result in results):
                    for pending_task in pending:
                        if pending_task is primary_task:
                            primary_cancel.set()
                        elif pending_task is alternate_task:
                            alternate_cancel.set()
                        pending_task.cancel()
                    if pending:
                        cancelled_results = await asyncio.gather(
                            *pending,
                            return_exceptions=True,
                        )
                        results.extend(
                            result
                            for result in cancelled_results
                            if is_dict(result)
                        )
                    break

            results.sort(key=lambda result: result["completed_at"])
            return results, alternate_started.is_set()
        except asyncio.CancelledError:
            for pending_task in {primary_task, alternate_task}:
                if not pending_task.done():
                    pending_task.cancel()
            await asyncio.gather(
                primary_task,
                alternate_task,
                return_exceptions=True,
            )
            raise

    async def find_user(
        self,
        guest_proxy_routes: list[str | None],
        *,
        max_attempts: int,
        effective_conclusive_threshold: int | None,
    ) -> _GuestLookupOutcome:
        """Try every alternative before retrying inconclusive routes. Keep
        definitive misses so a retry never repeats healthy route lookups."""
        outcome = self.outcome
        is_mps_lookup = self.is_mps_lookup
        last_guest_lookup_label: str | None = None
        last_guest_route_failure: str | None = None
        fallback_route_count = max(len(guest_proxy_routes) - 1, 0)
        configured_routes = list(enumerate(guest_proxy_routes))
        pending_routes = configured_routes.copy()
        recovery_probed: set[int] = set()
        for attempt in range(max_attempts):
            if attempt:
                retry_started = time.monotonic()
                await asyncio.sleep(MPS_GUEST_ROUTE_RETRY_DELAY_SECONDS * attempt)
                self.finish_handler_timing("fallback_retry", retry_started)
            retry_routes: list[tuple[int, str | None]] = []
            outcome.guest_route_init_failures = 0
            outcome.guest_lookup_failures = 0

            if is_mps_lookup:
                # Stable partition of the existing candidates, not a filter:
                # a deferred route still gets its turn if alternatives do
                # not resolve the profile or reach the conclusive threshold.
                pending_routes = sorted(
                    pending_routes,
                    key=lambda route: _mps_guest_route_is_deferred(self.site_api, route[1]),
                )
            handled_route_indexes: set[int] = set()
            conclusive_not_found = False
            for route_position, (route_index, route_proxy_url) in enumerate(
                pending_routes
            ):
                if route_index in handled_route_indexes:
                    continue
                if attempt:
                    logger.debug(
                        "[%s] [scrape_handler] Retrying guest route %s for user "
                        "%s (attempt %s/%s)",
                        self.worker_id,
                        _proxy_log_label(route_proxy_url),
                        self._user_label(),
                        attempt + 1,
                        max_attempts,
                    )
                elif route_index > 0:
                    if callable(self.record_handler_timing):
                        self.record_handler_timing("fallback_retry", 0.0)
                    if last_guest_route_failure is not None:
                        failure_reason = last_guest_route_failure
                    elif last_guest_lookup_label is None:
                        failure_reason = "Previous guest route could not initialize"
                    else:
                        failure_reason = (
                            f"User {self._user_label()} not found via "
                            f"guest proxy ({last_guest_lookup_label})"
                        )
                    logger.debug(
                        f"[{self.worker_id}] [scrape_handler] {failure_reason}; "
                        f"attempting geo-fallback route {route_index}/{fallback_route_count}: "
                        f"{_proxy_log_label(route_proxy_url)}"
                    )

                route_results: list[dict[str, Any]]
                if (
                    is_mps_lookup
                    and MPS_GUEST_LOOKUP_HEDGE_DELAY_SECONDS > 0
                    and attempt == 0
                    and route_position + 1 < len(pending_routes)
                ):
                    # A fast not-found on the primary can make a later
                    # geo-fallback the slowest lookup. Let that route use
                    # the same bounded hedge against the next distinct
                    # route; subsequent retry waves remain serial.
                    alternate_route = pending_routes[route_position + 1]
                    route_results, alternate_started = await self.run_hedged_guest_routes(
                        (route_index, route_proxy_url),
                        alternate_route,
                        "primary" if route_position == 0 else "fallback",
                        attempt=attempt,
                    )
                    if alternate_started:
                        handled_route_indexes.add(alternate_route[0])
                else:
                    route_results = [
                        await self.run_guest_route(route_index, route_proxy_url, attempt=attempt, selection_role="primary" if route_position == 0 else "fallback")
                    ]

                found_result = next(
                    (
                        result
                        for result in route_results
                        if result["status"] == "found"
                    ),
                    None,
                )
                if found_result is not None:
                    resolved_index = int(found_result["route_index"])
                    resolved_url: str | None = found_result["route_proxy_url"]
                    if resolved_index > 0 or attempt:
                        logger.debug(
                            "[%s] [scrape_handler] Resolved user %s via guest "
                            "route %s (%s, attempt %s/%s)",
                            self.worker_id,
                            self._user_label(),
                            resolved_index,
                            _proxy_log_label(resolved_url),
                            attempt + 1,
                            max_attempts,
                        )
                    outcome.user = found_result["route_user"]
                    outcome.authed = found_result["route_authed"]
                    outcome.resolved_route_url = resolved_url
                    outcome.resolved_route_index = resolved_index
                    break

                for route_result in route_results:
                    result_route_index = int(route_result["route_index"])
                    result_route_url: str | None = route_result["route_proxy_url"]
                    result_status = route_result["status"]
                    if result_status == "guest_init_failure":
                        outcome.guest_route_init_failures += 1
                        retry_routes.append((result_route_index, result_route_url))
                        last_guest_route_failure = (
                            "Previous guest route failed during initialization"
                        )
                    elif result_status in {"lookup_timeout", "lookup_error"}:
                        outcome.guest_lookup_failures += 1
                        retry_routes.append((result_route_index, result_route_url))
                        last_guest_route_failure = (
                            "Previous guest lookup timed out"
                            if result_status == "lookup_timeout"
                            else "Previous guest lookup failed"
                        )
                    elif result_status == "not_found":
                        last_guest_route_failure = None
                        last_guest_lookup_label = _proxy_log_label(result_route_url)
                        outcome.definitive_not_found_routes.add(result_route_index)

                if (
                    effective_conclusive_threshold is not None
                    and is_mps_lookup
                    and len(outcome.definitive_not_found_routes) >= effective_conclusive_threshold
                ):
                    conclusive_not_found = True
                    break

            if outcome.user or not retry_routes or (
                effective_conclusive_threshold is not None
                and is_mps_lookup
                and len(outcome.definitive_not_found_routes) >= effective_conclusive_threshold
            ) or conclusive_not_found:
                break
            pending_routes = (
                _select_mps_retry_routes(self.site_api, configured_routes, retry_routes,
                                         outcome.definitive_not_found_routes, recovery_probed)
                if is_mps_lookup else retry_routes
            )
        return outcome


async def _find_scrape_user(
    run: _ScrapeRun, normalized_task_username: str | None
) -> _GuestLookupOutcome:
    """The task's target user: through guest routes, or the task's own account."""
    payload, context = run.payload, run.context
    if run.uses_guest_auth:
        is_mps_lookup = run.track_invalid_user and run.content_type == ContentType.PROFILE
        if is_mps_lookup:
            run.guest_proxy_routes = _select_mps_guest_routes(
                run.site_api,
                run.guest_proxy_routes,
                payload.guest_proxy_alternatives,
            )
        effective_conclusive_threshold = (
            payload.conclusive_miss_threshold
            if payload.conclusive_miss_threshold is not None
            else MPS_GUEST_CONCLUSIVE_NOT_FOUND_THRESHOLD
        )
        max_attempts = MPS_GUEST_ROUTE_MAX_ATTEMPTS if is_mps_lookup else 1
        outcome = await _GuestRouteLookup(
            run, normalized_task_username, is_mps_lookup
        ).find_user(
            run.guest_proxy_routes,
            max_attempts=max_attempts,
            effective_conclusive_threshold=effective_conclusive_threshold,
        )
        if outcome.user:
            run.authed = outcome.authed
            run.resolved_route_url = outcome.resolved_route_url
            run.resolved_route_index = outcome.resolved_route_index
        return outcome
    run.resolved_route_url = get_auth_proxy_url(run.authed)
    run.resolved_route_index = 0 if run.resolved_route_url is not None else None
    lookup_started = time.monotonic()
    record_handler_timing = context.context.get("record_handler_timing")
    outcome = _GuestLookupOutcome()
    try:
        outcome.user = await _resolve_scrape_user(
            run.authed,
            user_id=run.user_id,
            username=normalized_task_username,
            worker_id=run.worker_id,
        )
    finally:
        if callable(record_handler_timing):
            record_handler_timing(
                "initial_lookup", (time.monotonic() - lookup_started) * 1000.0
            )
    return outcome


def _inconclusive_guest_lookup_result(
    run: _ScrapeRun, outcome: _GuestLookupOutcome, normalized_task_username: str | None
) -> TaskResult:
    guest_route_failures = outcome.guest_route_init_failures + outcome.guest_lookup_failures
    guest_proxy_routes = run.guest_proxy_routes
    if outcome.guest_lookup_failures:
        failure_detail = (
            f"{guest_route_failures} of "
            f"{len(guest_proxy_routes)} proxy route(s) failed "
            f"({outcome.guest_route_init_failures} initialization, "
            f"{outcome.guest_lookup_failures} lookup)"
        )
    else:
        failure_detail = (
            f"{outcome.guest_route_init_failures} of "
            f"{len(guest_proxy_routes)} proxy route(s) failed to initialize"
        )
    error_msg = (
        f"Could not conclusively resolve user "
        f"'{run.user_id or normalized_task_username}' via guest auth: "
        f"{failure_detail}"
    )
    logger.warning(f"[{run.worker_id}] [scrape_handler] {error_msg}")
    return TaskResult(
        success=False,
        message=error_msg,
        errors=[error_msg],
        metrics={
            "failure_kind": "guest_route_unavailable",
            "proxy_route_failures": guest_route_failures,
            "proxy_route_count": len(guest_proxy_routes),
            "proxy_url": None,
            "proxy_routes": guest_proxy_routes,
            "proxy_hop_used": None,
            "proxy_routes_attempted": sorted(outcome.guest_lookup_routes),
        },
        output={
            "proxy_url": None,
            "proxy_routes": guest_proxy_routes,
            "proxy_hop_used": None,
            "proxy_routes_attempted": sorted(outcome.guest_lookup_routes),
        },
        # MPS profile tasks are independent. Let the worker consume a
        # bounded recent-failure budget instead of cancelling the
        # entire batch on the first inconclusive proxy lookup.
        continue_job_on_failure=(
            run.track_invalid_user and run.content_type == ContentType.PROFILE
        ),
    )


async def _unresolved_user_result(
    run: _ScrapeRun,
    user: Any | None,
    outcome: _GuestLookupOutcome,
    normalized_task_username: str | None,
) -> TaskResult | None:
    """The result for a task whose user could not be resolved, or None.

    A task given only a username takes the resolved user's ID.
    """
    task, context, worker_id = run.task, run.context, run.worker_id
    user_id = run.user_id
    if user_id <= 0:
        if not normalized_task_username:
            error_msg = (
                f"Invalid user_id: {user_id}. Task.user_id must be a positive integer "
                f"for content_type '{run.content_type}' unless user_username is provided."
            )
            logger.error(f"[{worker_id}] [scrape_handler] {error_msg}")
            return TaskResult(success=False, message=error_msg, errors=[error_msg])
        if not user or getattr(user, "id", 0) <= 0:
            error_msg = f"Could not resolve user '{normalized_task_username}'"
            logger.error(f"[{worker_id}] [scrape_handler] {error_msg}")
            return TaskResult(success=False, message=error_msg, errors=[error_msg])
        run.user_id = user.id
        task.user_id = run.user_id
        return None
    if user:
        return None
    if run.uses_guest_auth and run.track_invalid_user:
        guest_route_failures = outcome.guest_route_init_failures + outcome.guest_lookup_failures
        if guest_route_failures > 0:
            route_summary = f": {len(outcome.definitive_not_found_routes)} route(s) returned 404, {guest_route_failures} route(s) inconclusive"
        else:
            route_summary = ""
        message = (
            f"User ID '{user_id}' not found via guest auth "
            f"(attempted {len(outcome.guest_lookup_routes)} proxy route(s){route_summary}); "
            "recorded in invalid_users"
        )
        task_proxy_routes = run.task_proxy_routes()
        result = TaskResult(
            success=True,
            message=message,
            output={
                "invalid_user": True,
                "user_id": user_id,
                "proxy_url": None,
                "proxy_routes": task_proxy_routes,
                "proxy_hop_used": None,
                "proxy_routes_attempted": sorted(outcome.guest_lookup_routes),
            },
            metrics={
                "items_processed": 0,
                "items_total": 0,
                "items_scraped": 0,
                "total_items": 0,
                "items_saved": 0,
                "worker_id": worker_id,
                "proxy_url": None,
                "proxy_routes": task_proxy_routes,
                "proxy_hop_used": None,
                "proxy_routes_attempted": sorted(outcome.guest_lookup_routes),
            },
        )
        _prepare_profile_completion(context, result)
        await _mark_user_invalid(
            task=task,
            context=context,
            user_id=user_id,
            reason="not_found",
        )
        result.completed_at = datetime.now(UTC).isoformat()
        return result
    error_msg = f"User ID '{user_id}' not found (auth: {getattr(run.authed, 'username', 'unknown')})"
    logger.error(f"[{worker_id}] [scrape_handler] {error_msg}")
    return TaskResult(success=False, message=error_msg, errors=[error_msg])


async def _confirm_empty_posts_user(
    run: _ScrapeRun, user: Any, normalized_task_username: str | None
) -> Any:
    """An unbounded OnlyFans Posts scrape of a profile reporting no posts
    refreshes the profile first, so a stale zero cannot end the scrape."""
    context, authed, user_id = run.context, run.authed, run.user_id
    refresh_user = getattr(authed, "get_user", None)
    if not callable(refresh_user):
        raise UnsupportedObjectError(
            f"Cannot confirm empty Posts count for user {user_id}: "
            "authenticated account does not support profile refresh"
        )
    refresh_started = time.monotonic()
    try:
        refreshed_user = await _try_get_user(authed, user_id, refresh=True)
    except Exception as refresh_exc:
        record_handler_timing = context.context.get("record_handler_timing")
        if callable(record_handler_timing):
            record_handler_timing(
                "refresh_api", (time.monotonic() - refresh_started) * 1000.0
            )
        raise RuntimeError(
            f"Could not refresh Posts count for user {user_id}: {refresh_exc}"
        ) from refresh_exc
    record_handler_timing = context.context.get("record_handler_timing")
    if callable(record_handler_timing):
        record_handler_timing(
            "refresh_api", (time.monotonic() - refresh_started) * 1000.0
        )
    if not _user_matches_identifier(
        refreshed_user,
        user_id=user_id,
        username=normalized_task_username,
    ):
        raise RuntimeError(
            f"Could not confirm empty Posts count for user {user_id}"
        )
    logger.info(
        "[%s] [scrape_handler] Refreshed zero-count OnlyFans profile "
        "before unbounded Posts scrape for user %s",
        run.worker_id,
        user_id,
    )
    return refreshed_user


class _ContentScrapeProgress:
    """Checkpoints a content scrape's counters on the task as pages arrive."""

    def __init__(
        self,
        run: _ScrapeRun,
        task_proxy_routes: list[str | None],
        expected_total_hint: int | None,
    ) -> None:
        self.run = run
        self.task_proxy_routes = task_proxy_routes
        self.expected_total_hint = expected_total_hint

    def _previous(self) -> tuple[int, int, int]:
        task = self.run.task
        previous_metrics = dict(task.result.metrics or {}) if task.result else {}
        prev_scraped = max(0, int(previous_metrics.get("items_scraped", 0) or 0))
        prev_saved = max(0, int(previous_metrics.get("items_saved", 0) or 0))
        prev_total = max(0, int(previous_metrics.get("items_total", 0) or 0))
        return prev_scraped, prev_saved, prev_total

    async def _persist(
        self, message: str, processed: int, total: int, scraped: int, saved: int
    ) -> None:
        await self.run.persist_result(
            TaskResult(
                success=True,
                message=message,
                metrics={
                    "items_processed": processed,
                    "items_total": total,
                    "items_scraped": scraped,
                    "total_items": total,
                    "items_saved": saved,
                    **self.run.route_fields(self.task_proxy_routes),
                },
                output=self.run.route_fields(self.task_proxy_routes),
                errors=[],
            )
        )

    async def scraped(self, completed_pages: int, total_pages: int, items_so_far: int) -> None:
        safe_completed_pages = max(0, int(completed_pages))
        safe_total_pages = max(0, int(total_pages))
        safe_scraped = max(0, int(items_so_far))
        prev_scraped, prev_saved, prev_total = self._previous()
        expected_total = max(0, int(self.expected_total_hint or 0))
        items_scraped_metric = max(prev_scraped, safe_scraped)
        items_saved_metric = prev_saved
        estimated_total = 0
        if (
            safe_completed_pages > 0
            and safe_total_pages > 0
            and safe_scraped > 0
        ):
            avg_per_page = max(
                1,
                (safe_scraped + safe_completed_pages - 1)
                // safe_completed_pages,
            )
            estimated_total = avg_per_page * safe_total_pages

        items_total_metric = max(
            prev_total,
            expected_total,
            estimated_total,
            items_scraped_metric,
        )
        # Once scrape pagination reports completion, trust exact scraped count.
        if (
            safe_total_pages > 0
            and safe_completed_pages >= safe_total_pages
            and safe_scraped > 0
        ):
            items_total_metric = items_scraped_metric
        await self._persist(
            (
                f"Scrape in progress: {items_scraped_metric}/{items_total_metric}"
                if items_total_metric > 0
                else f"Scrape in progress: {items_scraped_metric}"
            ),
            items_scraped_metric,
            items_total_metric,
            items_scraped_metric,
            items_saved_metric,
        )

    async def saved(self, processed: int, total: int, saved: int) -> None:
        safe_processed = max(0, int(processed))
        safe_total = max(0, int(total))
        safe_saved = max(0, int(saved))
        prev_scraped, prev_saved, prev_total = self._previous()
        expected_total = max(0, int(self.expected_total_hint or 0))

        items_scraped_metric = max(prev_scraped, safe_total, safe_processed)
        items_saved_metric = max(prev_saved, safe_saved)
        # Save callback's `total` is the exact number of scraped items selected
        # for DB persistence. Prefer it over optimistic scrape-stage totals.
        if safe_total > 0:
            items_total_metric = max(items_scraped_metric, safe_total)
        else:
            items_total_metric = max(
                prev_total,
                expected_total,
                items_scraped_metric,
                items_saved_metric,
            )
        await self._persist(
            (
                f"Save in progress: {items_saved_metric}/{items_total_metric}"
                if items_total_metric > 0
                else f"Save in progress: {items_saved_metric}"
            ),
            items_saved_metric,
            items_total_metric,
            items_scraped_metric,
            items_saved_metric,
        )


async def _scrape_listing_content(
    run: _ScrapeRun,
    user: Any,
    progress: _ContentScrapeProgress,
    *,
    content_type_str: str,
    profile_posts_total_hint: int | None,
) -> tuple[int, int, list[str], list[dict[str, Any]], dict[str, Any]]:
    """Scrape posts, messages, stories or highlights into a media selection."""
    task, context, worker_id = run.task, run.context, run.worker_id
    payload, site_key, user_id = run.payload, run.site_key, run.user_id
    content_type = run.content_type
    max_items = run.max_items
    assert content_type is not None
    # Flush the API-layer in-memory cache when rescrape_existing is
    # enabled so that get_messages() (which has a 1-hour CacheStats
    # TTL) re-fetches from the API instead of returning stale data.
    rescrape_existing = (
        bool(payload.rescrape_existing)
        if isinstance(payload, ScrapeTaskPayload)
        else True
    )
    if rescrape_existing and hasattr(user, "cache"):
        user.cache.flush()
        logger.debug(
            f"[{worker_id}] [scrape_handler] Flushed API cache for user "
            f"{user_id} (rescrape_existing=True)"
        )

    # Content rows reference the performer, and the download task
    # reads its identity from the database. Guest-auth and
    # unsubscribed targets have no subscription sync to create it.
    performer_payload = await serialize_user_write_payload(user)
    await run.database_writes.submit(
        DatabaseWriteOperation.UPSERT_USER,
        performer_payload,
        site=site_key,
        command_id=stable_command_id(
            "performer-v1",
            task.task_id,
            site_key,
            user_id,
            json.dumps(
                performer_payload,
                sort_keys=True,
                separators=(",", ":"),
            ),
        ),
    )

    from uuid import uuid4
    media_selection: dict[str, Any] = {"selection_id": uuid4().hex,
        "job_id": context.job.job_id, "task_id": task.task_id,
        "site": site_key, "auth_id": None if is_guest_auth(run.authed) else run.auth_id}
    if getattr(task.payload, "record_media_access", False):
        # A hosted front end's job keeps what the account was shown.
        media_selection["record_access"] = True
    async with open_video_covers(
        context, task, run.authed, route_url=run.resolved_route_url
    ) as covers:
        (
            items_scraped,
            items_saved,
            scrape_errors,
            media_urls,
        ) = await scrape_content_type(
            user,
            content_type,
            max_items,
            auth_name=str(getattr(run.authed, "username", "unknown")),
            worker_id=worker_id,
            job_id=context.job.job_id,
            auth_user_id=run.auth_id,
            on_scrape_progress=progress.scraped,
            on_save_progress=progress.saved,
            database_writes=run.database_writes,
            site=site_key,
            media_selection=media_selection,
            covers=covers,
        )
    if items_scraped > 0 and items_saved == 0 and (
        scrape_errors or media_selection.get("error_count")
    ):
        raise RuntimeError(
            f"None of {items_scraped} scraped {content_type_str} "
            "item(s) could be saved"
            + (f": {scrape_errors[0]}" if scrape_errors else "")
        )
    if (
        content_type == ContentType.POSTS
        and site_key == "onlyfans"
        and max_items is None
        and items_scraped == 0
    ):
        if scrape_errors:
            raise RuntimeError(scrape_errors[0])
        if profile_posts_total_hint and profile_posts_total_hint > 0:
            raise RuntimeError(
                "Posts scrape returned no items although the profile "
                f"reports {profile_posts_total_hint} posts"
            )
    return items_scraped, items_saved, scrape_errors, media_urls, media_selection


async def _scrape_profile_content(
    run: _ScrapeRun,
    user: Any,
    *,
    content_type_str: str,
    username_str: str,
    task_proxy_routes: list[str | None],
) -> TaskResult:
    """Write a profile and return the completion result prepared before the write."""
    task, context, worker_id = run.task, run.context, run.worker_id
    site_key, user_id, authed = run.site_key, run.user_id, run.authed
    items_scraped = 1
    scrape_errors: list[str] = []
    media_urls: list[dict[str, Any]] = []

    profile_user = user
    # Only attempt profile refresh if not already freshly resolved via guest auth
    if not run.uses_guest_auth and hasattr(authed, "get_user"):
        refresh_started = time.monotonic()
        try:
            refreshed_user = await asyncio.wait_for(
                _try_get_user(authed, user_id, refresh=True),
                timeout=_resolve_mps_guest_lookup_timeout(
                    context, run.resolved_route_url
                ),
            )
            if refreshed_user is not None:
                profile_user = refreshed_user
        except Exception as refresh_exc:
            logger.debug(
                f"[{worker_id}] [scrape_handler] Failed to refresh profile user {user_id}: {refresh_exc}",
                exc_info=True,
            )
        finally:
            record_handler_timing = context.context.get("record_handler_timing")
            if callable(record_handler_timing):
                record_handler_timing(
                    "refresh_api",
                    (time.monotonic() - refresh_started) * 1000.0,
                )

    record_handler_timing = context.context.get("record_handler_timing")
    api_started = time.monotonic()
    try:
        fetched_socials = await _fetch_profile_socials(
            profile_user,
            site_api=run.site_api,
            authed=authed,
            user_id=user_id,
            uses_guest_auth=run.uses_guest_auth,
            guest_proxy_routes=run.guest_proxy_routes,
            worker_id=worker_id,
        )
    finally:
        if callable(record_handler_timing):
            record_handler_timing(
                "refresh_api", (time.monotonic() - api_started) * 1000.0
            )

    serialization_started = time.monotonic()
    try:
        profile_payload = await serialize_user_write_payload(
            profile_user,
            sync_socials=True,
            socials=fetched_socials,
        )
    finally:
        if callable(record_handler_timing):
            record_handler_timing(
                "serialization",
                (time.monotonic() - serialization_started) * 1000.0,
            )

    profile_completion = _scrape_success_result(
        user_id=user_id, content_type_str=content_type_str,
        auth_username=getattr(authed, "username", "unknown"),
        items_scraped=items_scraped, items_saved=1,
        media_urls=media_urls, auth_id=run.auth_id, username_str=username_str,
        media_selection=None, resolved_route_url=run.resolved_route_url,
        task_proxy_routes=task_proxy_routes, resolved_route_index=run.resolved_route_index,
        worker_id=worker_id, scrape_errors=scrape_errors,
    )
    _prepare_profile_completion(context, profile_completion)

    release_fetch_capacity = context.context.get("release_fetch_capacity")
    if callable(release_fetch_capacity):
        release_fetch_capacity()
    await run.database_writes.submit(
        DatabaseWriteOperation.UPSERT_USER,
        profile_payload,
        site=site_key,
        command_id=stable_command_id(
            "profile-v1",
            task.task_id,
            site_key,
            user_id,
            json.dumps(
                profile_payload,
                sort_keys=True,
                separators=(",", ":"),
            ),
        ),
    )
    # This single-item write is already acknowledged. The completed
    # event and final TaskResult carry its exact counters;
    # intermediate checkpoints would immediately be superseded.
    return profile_completion


def _expected_scrape_total(run: _ScrapeRun, user: Any) -> tuple[int | None, int | None]:
    """The item count a scrape expects, and the profile's Posts count for Posts."""
    content_type, max_items = run.content_type, run.max_items
    profile_posts_total_hint: int | None = None
    if content_type == ContentType.POSTS:
        profile_posts_total_hint = max(0, int(getattr(user, "posts_count", 0) or 0))
    expected_total_hint: int | None = (
        max_items if max_items and max_items > 0 else None
    )
    if expected_total_hint is None:
        if content_type == ContentType.POSTS:
            expected_total_hint = profile_posts_total_hint
        elif content_type == ContentType.ARCHIVED_POSTS:
            expected_total_hint = max(
                0, int(getattr(user, "archived_posts_count", 0) or 0)
            )
        elif content_type == ContentType.PROFILE:
            expected_total_hint = 1
    return expected_total_hint, profile_posts_total_hint


async def _scrape_user_content(run: _ScrapeRun, user: Any) -> TaskResult:
    """Scrape the resolved user's content and report its progress events."""
    content_type = run.content_type
    worker_id = run.worker_id
    task_proxy_routes = run.task_proxy_routes()
    username_str = user.username
    content_type_str = _content_type_name(content_type)
    expected_total_hint, profile_posts_total_hint = _expected_scrape_total(run, user)

    # Publish started event
    await run.publish_progress(
        username=username_str,
        content_type_str=content_type_str,
        status="started",
        items_scraped=0,
        items_saved=0,
        total_items=expected_total_hint,
        description="started scrape_progress event",
    )
    # Reset persisted task counters at run start to prevent stale resume data
    # from a previous attempt from leaking into the current run.
    await run.persist_result(
        TaskResult(
            success=True,
            message="Scrape started",
            metrics={
                "items_processed": 0,
                "items_total": expected_total_hint or 0,
                "items_scraped": 0,
                "total_items": expected_total_hint or 0,
                "items_saved": 0,
                **run.route_fields(task_proxy_routes),
            },
            output=run.route_fields(task_proxy_routes),
            errors=[],
        )
    )

    try:
        media_selection: dict[str, Any] | None = None
        profile_completion: TaskResult | None = None
        scrape_errors: list[str] = []
        media_urls: list[dict[str, Any]] = []
        # Execute scrape for supported content types
        if content_type in (
            ContentType.POSTS,
            ContentType.ARCHIVED_POSTS,
            ContentType.MESSAGES,
            ContentType.STORIES,
            ContentType.HIGHLIGHTS,
        ):
            (
                items_scraped,
                items_saved,
                scrape_errors,
                media_urls,
                media_selection,
            ) = await _scrape_listing_content(
                run,
                user,
                _ContentScrapeProgress(run, task_proxy_routes, expected_total_hint),
                content_type_str=content_type_str,
                profile_posts_total_hint=profile_posts_total_hint,
            )
        elif content_type == ContentType.PROFILE:
            profile_completion = await _scrape_profile_content(
                run,
                user,
                content_type_str=content_type_str,
                username_str=username_str,
                task_proxy_routes=task_proxy_routes,
            )
            items_scraped = 1
            items_saved = 1
        else:
            items_scraped = 1
            items_saved = 0

        # Publish completed event
        await run.publish_progress(
            username=username_str,
            content_type_str=content_type_str,
            status="completed",
            items_scraped=items_scraped,
            items_saved=items_saved,
            total_items=items_scraped,
            description="completed scrape_progress event",
        )

        if profile_completion is not None:
            profile_completion.completed_at = datetime.now(UTC).isoformat()
            return profile_completion
        return _scrape_success_result(
            user_id=run.user_id, content_type_str=content_type_str,
            auth_username=getattr(run.authed, "username", "unknown"),
            items_scraped=items_scraped, items_saved=items_saved,
            media_urls=media_urls, auth_id=run.auth_id, username_str=username_str,
            media_selection=media_selection, resolved_route_url=run.resolved_route_url,
            task_proxy_routes=task_proxy_routes, resolved_route_index=run.resolved_route_index,
            worker_id=worker_id, scrape_errors=scrape_errors,
        )
    except Exception as exc:
        logger.warning(f"[{worker_id}] [scrape_handler] Scrape failed: {exc}")
        await run.publish_progress(
            username=username_str,
            content_type_str=content_type_str,
            status="failed",
            items_scraped=0,
            items_saved=0,
            total_items=0,
            description="failed scrape_progress event",
        )
        raise


async def scrape_task_handler(task: Task, context: TaskRunContext) -> TaskResult:
    """
    Execute a scrape task using USAPI.

    Expected task fields:
    - user_id: Numeric user ID to scrape (must be positive integer)
    - content_type: Type of content ("profile", "posts", "messages", etc.)
    - auth_id: Optional - specific auth account ID to use (if null, iterates through all auths)
    - payload: Additional scraping configuration
      - max_items: Maximum number of items to scrape (REQUIRED - no default)

    Note: user_id must be a positive integer. Use resolve_user_identifier() to convert
    usernames to user IDs before creating tasks.

    Args:
        task: Task to execute
        context: Execution context containing job, storage, and worker context

    Returns:
        TaskResult with scrape outcome
    """
    transient_user: Any | None = None
    transient_auth: Any | None = None
    try:
        if context.database_writes is None:
            raise RuntimeError("Database writer is unavailable")
        user_id = _coerce_user_id(task.user_id)
        content_type = task.content_type
        payload = task.payload
        site_key = (task.site_name or context.site or "").strip().lower()
        if not site_key:
            raise RuntimeError("Scrape task is missing a database site")
        is_paid_content_feed = (
            isinstance(payload, ScrapeTaskPayload) and payload.paid_content_feed
        )

        if content_type is None and not is_paid_content_feed:
            error_msg = "Task.content_type is required for SCRAPE tasks"
            logger.error(f"[scrape_handler] {error_msg}")
            return TaskResult(success=False, message=error_msg, errors=[error_msg])

        auth_id = task.auth_id
        worker_id = context.worker_id or "unknown"

        # Special case: Get subscriptions for authenticated account
        if content_type == ContentType.SUBSCRIPTIONS:
            logger.info(
                f"[{worker_id}] [scrape_handler] Starting subscription scrape: auth_id={auth_id}"
            )
            return await handle_get_subscriptions(task, context)

        # Validate max_items exists in payload
        if not task.payload or not hasattr(task.payload, "max_items"):
            error_msg = "max_items is required in task payload"
            logger.error(f"[scrape_handler] {error_msg}")
            return TaskResult(success=False, message=error_msg, errors=[error_msg])

        uses_guest_auth = (
            isinstance(payload, ScrapeTaskPayload) and payload.use_guest_auth
        )

        # Get site API instance
        site_api = context.site_api
        if not site_api:
            error_msg = "No API instance available - worker not properly initialized"
            logger.error(f"[{worker_id}] [scrape_handler] {error_msg}")
            return TaskResult(
                success=False, message=error_msg, errors=["Missing API context"]
            )

        run = _ScrapeRun(
            task=task,
            context=context,
            database_writes=context.database_writes,
            payload=payload,
            site_key=site_key,
            site_api=site_api,
            worker_id=worker_id,
            user_id=user_id,
            content_type=content_type,
            max_items=payload.max_items,
            uses_guest_auth=uses_guest_auth,
            guest_proxy_routes=_guest_route_plan(payload, uses_guest_auth),
            track_invalid_user=(
                bool(payload.track_invalid_user)
                if isinstance(payload, ScrapeTaskPayload)
                else False
            ),
            auth_id=auth_id,
        )
        if uses_guest_auth:
            run.auth_id = None
            if is_paid_content_feed:
                failure = await _resolve_paid_feed_guest_auth(run)
                if failure is not None:
                    return failure
        else:
            failure = await _resolve_task_auth(run)
            if failure is not None:
                return failure

        if is_paid_content_feed:
            return await _run_paid_content_feed(run)

        normalized_task_username = _normalize_username(task.user_username)
        lookup = await _find_scrape_user(run, normalized_task_username)
        user = lookup.user

        guest_route_failures = lookup.guest_route_init_failures + lookup.guest_lookup_failures
        effective_threshold = (
            payload.conclusive_miss_threshold
            if payload.conclusive_miss_threshold is not None
            else MPS_GUEST_CONCLUSIVE_NOT_FOUND_THRESHOLD
        )
        conclusive_target = (
            effective_threshold
            if effective_threshold is not None
            else 2
        )
        has_conclusive_not_found = (
            len(lookup.definitive_not_found_routes) >= conclusive_target
            and run.track_invalid_user
            and content_type == ContentType.PROFILE
            and user_id > 0
        )
        if (
            not user
            and uses_guest_auth
            and guest_route_failures > 0
            and not has_conclusive_not_found
        ):
            return _inconclusive_guest_lookup_result(run, lookup, normalized_task_username)

        unresolved = await _unresolved_user_result(run, user, lookup, normalized_task_username)
        if unresolved is not None:
            return unresolved

        if (
            uses_guest_auth
            and run.track_invalid_user
            and content_type == ContentType.PROFILE
        ):
            transient_user = user
            transient_auth = run.authed
        if (
            site_key == "onlyfans"
            and content_type == ContentType.POSTS
            and run.max_items is None
            and max(0, int(getattr(user, "posts_count", 0) or 0)) == 0
        ):
            user = await _confirm_empty_posts_user(run, user, normalized_task_username)

        return await _scrape_user_content(run, user)

    except Exception as exc:
        from ...ledger_runtime import caused_by_database_outage

        if caused_by_database_outage(exc):
            raise  # A failed result would never be retried.
        worker_id = context.worker_id or "unknown"
        logger.exception(f"[{worker_id}] [scrape_handler] Scrape task failed")
        return TaskResult(
            success=False,
            message=f"Scrape failed: {exc!s}",
            errors=[str(exc)],
        )
    finally:
        if transient_user is not None and transient_auth is not None:
            transient_auth.release_user(transient_user.id)
