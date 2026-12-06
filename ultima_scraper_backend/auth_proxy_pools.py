"""The proxies a signed-in account may use, and the one each of its tasks takes.

An account's ``proxy_id`` (``user_auths``) is its primary proxy: it signs in,
is tested and plays media through it. The network settings can give it more,
by proxy and by proxy group (``Network.auth_proxy_pools``); each task of the
account then takes whichever of them has the fewest tasks running through it,
and keeps it for the whole task, so the links it fetches and the files it
downloads come through one IP.

Proxies are named by their configured, credential-free ``url``.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import logging
import math
import time
import uuid
from collections.abc import AsyncGenerator, Iterable, Sequence
from contextvars import ContextVar
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

if TYPE_CHECKING:
    from .config import AuthProxyPool, Network

logger = logging.getLogger(__name__)

LEASE_SECONDS = 120.0
RENEW_SECONDS = LEASE_SECONDS / 3
KEY_PREFIX = "usr:auth_proxy_tasks:"
# Set while a proxy is benched after a signed-in request got HTTP 429.
BENCH_PREFIX = "usr:auth_proxy_benched:"
# The key of the scrape output a dependent download reads its proxy from.
OUTPUT_KEY = "auth_proxy_id"


def pool_key(site: str, auth_id: int) -> str:
    return f"{site.strip().lower()}:{int(auth_id)}"


def _pools(network: Any) -> dict[str, AuthProxyPool]:
    return getattr(network, "auth_proxy_pools", None) or {}


def _group_of(network: Any, proxy_url: str) -> str | None:
    return next((getattr(proxy, "group", None) for proxy in network.proxies if proxy.url == proxy_url), None)


def stored_pool(network: Network, site: str, auth_id: int) -> AuthProxyPool | None:
    return _pools(network).get(pool_key(site, auth_id))


def _enabled_urls(network: Network) -> dict[str, Any]:
    return {proxy.url: proxy for proxy in network.proxies if proxy.url and getattr(proxy, "enabled", True)}


def auth_proxy_ids(
    network: Network, site: str, auth_id: int, proxy_id: str | None
) -> list[str]:
    """The enabled proxies the account may use, primary first: its own list,
    then the members of its groups in the network's order, then ``proxy_id``
    when it is in neither."""
    enabled = _enabled_urls(network)
    pool = stored_pool(network, site, auth_id)
    chosen: list[str] = []
    if pool is not None:
        chosen.extend(pool.proxy_ids)
        groups = set(pool.proxy_groups)
        chosen.extend(proxy.url for proxy in network.proxies if getattr(proxy, "group", None) in groups)
    if proxy_id:
        chosen.append(proxy_id)
    return [url for url in dict.fromkeys(chosen) if url in enabled]


def primary_proxy_id(network: Network, proxy_ids: Sequence[str], proxy_groups: Sequence[str]) -> str | None:
    """The first listed proxy, else the first enabled member of a listed group."""
    if proxy_ids:
        return proxy_ids[0]
    enabled = _enabled_urls(network)
    groups = set(proxy_groups)
    return next((proxy.url for proxy in network.proxies if getattr(proxy, "group", None) in groups and proxy.url in enabled), None)


def set_pool(
    network: Network, site: str, auth_id: int, proxy_ids: Sequence[str], proxy_groups: Sequence[str]
) -> str | None:
    """Store the account's proxies and return its primary. One proxy and no
    group needs no entry: ``proxy_id`` alone says it."""
    from .config import AuthProxyPool

    proxy_ids = list(dict.fromkeys(url.strip() for url in proxy_ids if url and url.strip()))
    proxy_groups = list(dict.fromkeys(name.strip() for name in proxy_groups if name and name.strip()))
    key = pool_key(site, auth_id)
    if len(proxy_ids) <= 1 and not proxy_groups:
        network.auth_proxy_pools.pop(key, None)
    else:
        network.auth_proxy_pools[key] = AuthProxyPool(proxy_ids=proxy_ids, proxy_groups=proxy_groups)
    return primary_proxy_id(network, proxy_ids, proxy_groups)


def pool_fields(network: Network, site: str, auth_id: int, proxy_id: str | None) -> dict[str, list[str]]:
    """``proxy_ids`` and ``proxy_groups`` as the auth views show them."""
    pool = stored_pool(network, site, auth_id)
    if pool is None:
        return {"proxy_ids": [proxy_id] if proxy_id else [], "proxy_groups": []}
    proxy_ids = list(pool.proxy_ids)
    if proxy_id and proxy_id not in proxy_ids and not pool.proxy_groups:
        proxy_ids.insert(0, proxy_id)
    return {"proxy_ids": proxy_ids, "proxy_groups": list(pool.proxy_groups)}


def uses_proxy(network: Network, site: str, auth_id: int, proxy_id: str | None, proxy_url: str) -> bool:
    """Whether the account may use ``proxy_url``, enabled or not."""
    if proxy_id == proxy_url:
        return True
    pool = stored_pool(network, site, auth_id)
    if pool is None:
        return False
    if proxy_url in pool.proxy_ids:
        return True
    group = _group_of(network, proxy_url)
    return group is not None and group in pool.proxy_groups


def pooled_auths(network: Network, proxy_url: str) -> list[tuple[str, int]]:
    """``(site, auth_id)`` of every account whose stored pool names ``proxy_url``,
    by itself or through its group."""
    group = _group_of(network, proxy_url)
    found: list[tuple[str, int]] = []
    for key, pool in _pools(network).items():
        if proxy_url in pool.proxy_ids or (group is not None and group in pool.proxy_groups):
            site, _, auth_id = key.rpartition(":")
            with contextlib.suppress(ValueError):
                found.append((site, int(auth_id)))
    return found


def replace_proxy(network: Network, old: str, new: str | None) -> int:
    """Swap ``old`` for ``new`` (or drop it) in every stored pool; returns how many changed."""
    changed = 0
    for pool in _pools(network).values():
        if old in pool.proxy_ids:
            urls = [new if url == old else url for url in pool.proxy_ids]
            pool.proxy_ids = list(dict.fromkeys(url for url in urls if url))
            changed += 1
    return changed


def remove_from_pool(network: Network, site: str, auth_id: int, proxy_id: str | None, proxy_url: str) -> str | None:
    """Take ``proxy_url`` out of the account's own list; returns the new primary."""
    fields = pool_fields(network, site, auth_id, proxy_id)
    proxy_ids = [url for url in fields["proxy_ids"] if url != proxy_url]
    return set_pool(network, site, auth_id, proxy_ids, fields["proxy_groups"])


# -- Picking a proxy per task ---------------------------------------------------


def _lease_key(proxy_id: str) -> str:
    return KEY_PREFIX + hashlib.sha256(proxy_id.encode()).hexdigest()[:24]


def _bench_key(proxy_id: str) -> str:
    return BENCH_PREFIX + hashlib.sha256(proxy_id.encode()).hexdigest()[:24]


class TaskProxyLeases:
    """How many tasks run through each proxy, across workers and backends.

    Each task holds a lease (a sorted-set member scored by its expiry) on its
    proxy, renewed while it runs, so a worker that dies stops counting."""

    def __init__(self, client: Any, *, lease_seconds: float = LEASE_SECONDS) -> None:
        self.client = client
        self.lease_seconds = lease_seconds

    async def running(self, proxy_ids: Iterable[str]) -> dict[str, int]:
        now = time.time()
        counts: dict[str, int] = {}
        for proxy_id in proxy_ids:
            key = _lease_key(proxy_id)
            await self.client.zremrangebyscore(key, "-inf", now)
            counts[proxy_id] = int(await self.client.zcard(key))
        return counts

    async def take(self, proxy_id: str, member: str) -> None:
        key = _lease_key(proxy_id)
        await self.client.zadd(key, {member: time.time() + self.lease_seconds})
        await self.client.expire(key, int(self.lease_seconds * 2))

    async def release(self, proxy_id: str, member: str) -> None:
        await self.client.zrem(_lease_key(proxy_id), member)

    async def bench(self, proxy_id: str, seconds: float) -> None:
        """Keep new tasks off ``proxy_id`` for ``seconds``; a longer bench
        already set is kept."""
        key = _bench_key(proxy_id)
        ttl = max(1, math.ceil(seconds))
        current = await self.client.ttl(key)
        if current is None or int(current) < ttl:
            await self.client.set(key, "1", ex=ttl)

    async def benched(self, proxy_ids: Iterable[str]) -> set[str]:
        return {proxy_id for proxy_id in proxy_ids if await self.client.exists(_bench_key(proxy_id))}


def least_busy(proxy_ids: Sequence[str], running: dict[str, int]) -> str:
    """Fewest running tasks; ties go to the earlier proxy."""
    return min(proxy_ids, key=lambda proxy_id: (running.get(proxy_id, 0), proxy_ids.index(proxy_id)))


async def pick(leases: TaskProxyLeases | None, proxy_ids: Sequence[str]) -> str:
    """The least busy proxy that is not benched for HTTP 429; when every one
    is benched, the least busy of all."""
    if len(proxy_ids) == 1 or leases is None:
        return proxy_ids[0]
    try:
        benched = await leases.benched(proxy_ids)
        usable = [proxy_id for proxy_id in proxy_ids if proxy_id not in benched] or list(proxy_ids)
        return least_busy(usable, await leases.running(usable))
    except asyncio.CancelledError:
        raise
    except Exception:  # noqa: BLE001 - Redis down: the primary still works
        logger.warning("Could not count tasks per proxy; using the account's first proxy", exc_info=True)
        return proxy_ids[0]


@contextlib.asynccontextmanager
async def holding(leases: TaskProxyLeases | None, proxy_id: str, task_id: str) -> AsyncGenerator[None]:
    """Count the task against ``proxy_id`` while it runs."""
    if leases is None:
        yield
        return
    member = f"{task_id}|{uuid.uuid4().hex}"

    async def renew() -> None:
        while True:
            await asyncio.sleep(RENEW_SECONDS)
            with contextlib.suppress(Exception):
                await leases.take(proxy_id, member)

    try:
        await leases.take(proxy_id, member)
    except Exception:  # noqa: BLE001 - uncounted is better than not running
        logger.debug("Could not count a task against its proxy", exc_info=True)
        yield
        return
    renewer = asyncio.create_task(renew())
    try:
        yield
    finally:
        renewer.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await renewer
        with contextlib.suppress(Exception):
            await leases.release(proxy_id, member)


def inherited_proxy_id(previous_output: Any) -> str | None:
    """The proxy the task this one depends on ran through, when it says. With
    several dependencies, ``previous_output`` maps each to its output."""
    if not isinstance(previous_output, dict):
        return None
    if isinstance(previous_output.get(OUTPUT_KEY), str):
        return previous_output[OUTPUT_KEY]
    for output in previous_output.values():
        if isinstance(output, dict) and isinstance(output.get(OUTPUT_KEY), str):
            return output[OUTPUT_KEY]
    return None


def choose_for_task(proxy_ids: Sequence[str], inherited: str | None) -> str | None:
    """A dependent task keeps the proxy its links were signed through, while
    the account may still use it; ``None`` means pick one."""
    if inherited is not None and inherited in proxy_ids:
        return inherited
    return None


# -- Running a task through its proxy -------------------------------------------

_TASK_PROXY_URL: ContextVar[str | None] = ContextVar("usr_task_proxy_url", default=None)


def current_task_proxy_url() -> str | None:
    """The running task's proxy, with credentials, when it was given one."""
    return _TASK_PROXY_URL.get()


def _api_use_proxy() -> Any:
    try:
        from ultima_scraper_api.managers.session_manager import use_proxy
    except ImportError:  # an API library without per-task routes
        return None
    return use_proxy


def _host_port(url: str) -> tuple[str, int | None] | None:
    try:
        parts = urlsplit(url.strip())
        return (parts.hostname or "").lower(), parts.port
    except ValueError:
        return None


def proxy_id_for_route(network: Any, route_key: str) -> str | None:
    """The configured proxy a route key (a proxy URL with credentials) is."""
    wanted = _host_port(route_key)
    if wanted is None or not wanted[0]:
        return None
    return next((proxy.url for proxy in network.proxies if _host_port(proxy.url) == wanted), None)


_bench_writes: set[asyncio.Task[None]] = set()


def bench_listener(network: Any, leases: TaskProxyLeases) -> Any:
    """Records the API library's benched signed-in routes in Redis, so every
    worker's next pick avoids them."""

    def heard(route_key: str, seconds: float) -> None:
        proxy_id = proxy_id_for_route(network, route_key)
        if proxy_id is None:
            return
        logger.info("Proxy benched for %.0fs after HTTP 429; new tasks avoid it", seconds)

        async def record() -> None:
            try:
                await leases.bench(proxy_id, seconds)
            except Exception:  # noqa: BLE001 - only steers picks; never fails a request
                logger.debug("Could not record a benched proxy", exc_info=True)

        write = asyncio.get_running_loop().create_task(record())
        _bench_writes.add(write)
        write.add_done_callback(_bench_writes.discard)

    return heard


def _install_bench_listener(network: Any, leases: TaskProxyLeases | None) -> None:
    try:
        from ultima_scraper_api.managers.session_manager import configure_route_benched_listener
    except ImportError:  # an API library that does not report benches
        return
    if leases is not None:
        configure_route_benched_listener(bench_listener(network, leases))


@contextlib.asynccontextmanager
async def task_proxy(
    config: Any, redis_client: Any, *, site: str, auth_id: int | None, task_id: str, previous_output: Any = None
) -> AsyncGenerator[str | None]:
    """Run a task through one of its account's proxies; yields the proxy's
    ``url``, or None when the account has just its own proxy (or none)."""
    use_proxy = _api_use_proxy()
    network = getattr(getattr(config, "settings", None), "network", None)
    leases = TaskProxyLeases(redis_client) if redis_client is not None else None
    if network is not None:
        # Every task, so a 429 any task sees steers the others' picks.
        _install_bench_listener(network, leases)
    if auth_id is None or use_proxy is None or network is None or stored_pool(network, site, auth_id) is None:
        yield None
        return
    proxy_ids = auth_proxy_ids(network, site, auth_id, None)
    if len(proxy_ids) < 2:
        yield None
        return
    from .usapi_initializer import resolve_proxy_url

    chosen = choose_for_task(proxy_ids, inherited_proxy_id(previous_output)) or await pick(leases, proxy_ids)
    proxy_url = resolve_proxy_url(chosen, config=config)
    if proxy_url is None:
        yield None
        return
    token = _TASK_PROXY_URL.set(proxy_url)
    try:
        with use_proxy(proxy_url):
            async with holding(leases, chosen, task_id):
                yield chosen
    finally:
        _TASK_PROXY_URL.reset(token)


def record_proxy(result: Any, proxy_id: str | None) -> None:
    """Note the task's proxy in its output, for the tasks that depend on it."""
    output = getattr(result, "output", None)
    if proxy_id is not None and isinstance(output, dict):
        output.setdefault(OUTPUT_KEY, proxy_id)


def task_auth_id(task: Any) -> int | None:
    """The account a task runs as, as the worker reads it when loading it."""
    raw = getattr(task, "auth_id", None)
    payload = getattr(task, "payload", None)
    if raw is None and payload is not None:
        raw = getattr(payload, "auth_id", None)
        if raw is None:
            raw = getattr(payload, "account_id", None)
    try:
        return int(raw) if raw is not None else None
    except (TypeError, ValueError):
        return None
