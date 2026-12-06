"""Reconcile plugin-owned proxies without touching another provider's entries."""

from __future__ import annotations

import asyncio
import hashlib
import json
from collections.abc import AsyncIterator, Generator, Iterable, Iterator, Sequence
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

from fastapi import HTTPException, Request
from pydantic import BaseModel, ConfigDict, Field, field_validator
from sqlalchemy import text
from sqlmodel import select
from ultima_scraper_core.processes import finish_owned
from ultima_scraper_db_archive import UserAuthModel
from ultima_scraper_db_archive.global_db import get_global_session

from ..config import Network, PluginProxyOwner, Proxy, UltimaScraperCollectionConfig
from ..database.factory import MultiSiteDatabaseManager
from ..database.threads import run_database_call
from ..helpers.json_values import is_json_array, is_json_object
from ..plugin_system.permissions import PluginCapability

if TYPE_CHECKING:
    from ..plugin_system.platform import PluginPlatform

# One account using a proxy: proxy_id, user_id, username and site.
AssignedAccount = dict[str, Any]


class ProviderProxy(BaseModel):
    model_config = ConfigDict(extra="forbid")
    provider_id: str = Field(min_length=1, max_length=128)
    url: str = Field(min_length=1, max_length=2048)
    username: str = Field(min_length=1, max_length=512)
    password: str = Field(min_length=1, max_length=4096, repr=False)

    @field_validator("url")
    @classmethod
    def endpoint(cls, value: str) -> str:
        parts = urlsplit(value)
        if (
            parts.scheme not in {"http", "https", "socks5"}
            or not parts.hostname
            or not parts.port
            or parts.username
            or parts.password
            or parts.path not in {"", "/"}
            or parts.query
            or parts.fragment
        ):
            raise ValueError(
                "Proxy requires an endpoint without credentials, path or query"
            )
        host = (
            f"[{parts.hostname}]" if ":" in parts.hostname else parts.hostname.lower()
        )
        return f"{parts.scheme}://{host}:{parts.port}"


class ProxySyncRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    source: str = Field(pattern=r"^[a-z][a-z0-9_.-]{0,63}$")
    proxies: list[ProviderProxy] = Field(min_length=1, max_length=20000)
    idempotency_key: str = Field(min_length=1, max_length=128)
    default_group: str = Field(default="Webshare", max_length=128)


@contextmanager
def proxy_assignment_lock() -> Generator[None]:
    """All control-plane assignment writers share this management DB lock.

    It is a transaction lock, so it also works behind transaction PgBouncer.
    Site commits finish before the lock's management transaction is released.
    """
    with get_global_session() as session:
        session.connection().execute(
            text("SELECT pg_advisory_xact_lock(hashtext('usr:proxy-assignments'))")
        )
        yield


async def guard_proxy_assignment(request: Request) -> AsyncIterator[None]:
    """FastAPI dependency held until an assignment-writing request completes."""
    body = await request.json()

    def requested_proxies(value: object) -> Iterator[str]:
        if is_json_object(value):
            for key, item in value.items():
                if key in {"proxy_id", "proxy_url"} and isinstance(item, str) and item:
                    yield item
                elif key == "proxy_ids" and is_json_array(item):
                    # An account's several proxies (auth_proxy_pools).
                    yield from (url for url in item if isinstance(url, str) and url)
                elif is_json_object(item) or is_json_array(item):
                    yield from requested_proxies(item)
        elif is_json_array(value):
            for item in value:
                yield from requested_proxies(item)

    targets = set(requested_proxies(body))
    from ultima_scraper_core import archive_database_url

    if not targets or not archive_database_url():
        yield
        return
    context = proxy_assignment_lock()
    acquire = asyncio.create_task(run_database_call(context.__enter__))
    try:
        await asyncio.shield(acquire)
    except asyncio.CancelledError:
        await finish_owned(acquire)
        await finish_owned(
            asyncio.create_task(run_database_call(context.__exit__, None, None, None))
        )
        raise
    try:
        config = await run_database_call(
            UltimaScraperCollectionConfig.load_or_create_default_config
        )
        available = {proxy.url for proxy in config.settings.network.proxies}
        if not targets <= available:
            raise HTTPException(
                status_code=409,
                detail="Assigned proxy is no longer configured; reload and retry",
            )
        yield
    finally:
        await finish_owned(
            asyncio.create_task(run_database_call(context.__exit__, None, None, None))
        )


def assigned_accounts(urls: Iterable[str], network: Network | None = None) -> list[AssignedAccount]:
    """Fail closed: an unavailable site cannot prove that a proxy is unused.
    With ``network``, an account that lists a proxy among several, or through
    its group, counts as assigned to it too."""
    urls = set(urls)
    if not urls:
        return []
    pooled: dict[str, dict[int, set[str]]] = {}
    if network is not None:
        from ..auth_proxy_pools import pooled_auths

        for url in urls:
            for site_name, auth_id in pooled_auths(network, url):
                pooled.setdefault(site_name, {}).setdefault(auth_id, set()).add(url)
    manager = MultiSiteDatabaseManager()
    from ultima_scraper_api import get_enabled_sites

    sites = set(manager.get_all_sites()) | {
        site.lower() for site in get_enabled_sites()
    }
    records: list[AssignedAccount] = []
    for site in sites:
        try:
            database = manager.get_or_create_manager(site)
        except Exception as error:
            raise ValueError("Cannot verify proxy account assignments") from error
        try:
            with database.get_session() as session:
                for auth in session.exec(
                    select(UserAuthModel).where(UserAuthModel.proxy_id.in_(list(urls)))
                ).all():
                    records.append(
                        {
                            "proxy_id": auth.proxy_id,
                            "user_id": auth.user_id,
                            "username": auth.username,
                            "site": site,
                        }
                    )
                by_id = pooled.get(site.lower(), {})
                if by_id:
                    for auth in session.exec(
                        select(UserAuthModel).where(UserAuthModel.id.in_(list(by_id)))
                    ).all():
                        records.extend(
                            {
                                "proxy_id": url,
                                "user_id": auth.user_id,
                                "username": auth.username,
                                "site": site,
                            }
                            for url in sorted(by_id[auth.id])
                            if url != auth.proxy_id
                        )
        except Exception as error:
            raise ValueError("Cannot verify proxy account assignments") from error
    return records


def reconcile_proxies(
    existing: Sequence[Proxy],
    incoming: Sequence[ProviderProxy],
    *,
    plugin_id: str,
    source: str,
    default_group: str,
    accounts: Iterable[AssignedAccount],
) -> tuple[list[Proxy], dict[str, int], set[str]]:
    """Pure reconciliation used by the broker and regression tests."""
    targets = {item.url: item for item in incoming}
    if len(targets) != len(incoming) or len(
        {item.provider_id for item in incoming}
    ) != len(incoming):
        raise ValueError("Provider snapshot contains duplicate proxies")
    assigned = {item["proxy_id"] for item in accounts}
    counts = dict.fromkeys(
        [
            "added",
            "adopted",
            "updated",
            "unchanged",
            "deleted",
            "disabled",
            "retained_assigned",
            "conflicts",
        ],
        0,
    )
    result: list[Proxy] = []
    changed: set[str] = set()
    for original in existing:
        proxy = original.model_copy(deep=True)
        owner = proxy.managed_by
        incoming_proxy = targets.pop(proxy.url, None)
        own = owner and owner.plugin_id == plugin_id and owner.source == source
        if incoming_proxy:
            if owner and not own:
                counts["conflicts"] += 1
            else:
                credentials_changed = (
                    proxy.username != incoming_proxy.username
                    or proxy.password != incoming_proxy.password
                )
                proxy.username, proxy.password = (
                    incoming_proxy.username,
                    incoming_proxy.password,
                )
                proxy.managed_by = PluginProxyOwner(
                    plugin_id=plugin_id,
                    source=source,
                    provider_id=incoming_proxy.provider_id,
                )
                counts[
                    "adopted"
                    if owner is None
                    else "updated"
                    if credentials_changed
                    or owner.provider_id != incoming_proxy.provider_id
                    else "unchanged"
                ] += 1
                if credentials_changed:
                    changed.add(proxy.url)
        elif own:
            if proxy.url not in assigned:
                counts["deleted"] += 1
                continue
            counts["retained_assigned"] += 1
            if proxy.enabled:
                counts["disabled"] += 1
                changed.add(proxy.url)
            proxy.enabled = False
        result.append(proxy)
    for item in targets.values():
        result.append(
            Proxy(
                url=item.url,
                username=item.username,
                password=item.password,
                group=default_group,
                managed_by=PluginProxyOwner(
                    plugin_id=plugin_id, source=source, provider_id=item.provider_id
                ),
            )
        )
        counts["added"] += 1
    return result, counts, changed


def sync_plugin_proxies(
    platform: PluginPlatform, plugin_id: str, request: ProxySyncRequest
) -> tuple[UltimaScraperCollectionConfig, dict[str, Any], list[AssignedAccount], bool]:
    from ..api.routes.proxies import persist_proxy_config

    def require_permission() -> None:
        record = platform.require_scope(plugin_id, "proxy_sources", request.source)
        if not platform.has_plugin_capability(record, PluginCapability.PROXIES_SYNC):
            raise PermissionError("Proxy sync permission is required")

    fingerprint = hashlib.sha256(
        json.dumps(request.model_dump(), sort_keys=True).encode()
    ).hexdigest()
    receipt_key = plugin_id + ":" + request.source
    with proxy_assignment_lock():
        require_permission()
        # Always load after acquiring the assignment lock, never apply to the
        # request dependency's potentially stale settings object.
        config = UltimaScraperCollectionConfig.load_or_create_default_config()
        network = config.settings.network
        previous = network.plugin_sync_receipts.get(receipt_key)
        if previous and previous["idempotency_key"] == request.idempotency_key:
            if previous["fingerprint"] != fingerprint:
                raise ValueError("Proxy sync key was already used for another snapshot")
            accounts = assigned_accounts(
                {
                    proxy.url
                    for proxy in network.proxies
                    if proxy.managed_by
                    and proxy.managed_by.plugin_id == plugin_id
                    and proxy.managed_by.source == request.source
                },
                network,
            )
            return config, previous["result"], accounts, True
        accounts = assigned_accounts({proxy.url for proxy in network.proxies}, network)
        proxies, counts, changed = reconcile_proxies(
            network.proxies,
            request.proxies,
            plugin_id=plugin_id,
            source=request.source,
            default_group=request.default_group,
            accounts=accounts,
        )
        require_permission()
        network.proxies = proxies
        result: dict[str, Any] = {"status": "success", **counts}
        network.plugin_sync_receipts[receipt_key] = {
            "idempotency_key": request.idempotency_key,
            "fingerprint": fingerprint,
            "result": result,
        }
        persist_proxy_config(config)
        return (
            config,
            result,
            [item for item in accounts if item["proxy_id"] in changed],
            False,
        )
