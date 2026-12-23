"""Create upload accounts automatically, verifying through a temporary mailbox.

The account row is written first with status ``creating`` so the UI shows it
straight away; it turns ``active`` with its credentials and quota, or
``error`` with the reason. A host that asks for a captcha stops the creation:
that account has to be made by hand.
"""

from __future__ import annotations

import asyncio
import logging

import aiohttp

from . import accounts, tempmail
from .providers import CaptchaRequired, get_provider

logger = logging.getLogger(__name__)

_background: set[asyncio.Task[None]] = set()


def _http() -> aiohttp.ClientSession:
    return aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=120))


async def fill_account(account_id: int, provider_name: str, temp_mail: str | None) -> None:
    """Create the host account for row ``account_id`` (status ``creating``)."""
    provider = get_provider(provider_name)
    try:
        async with _http() as http:
            mailbox = None
            if provider.requires_mailbox:
                mail = tempmail.get_provider(temp_mail)
                mailbox = await mail.create(http)
            created = await provider.create_account(http, mailbox)
            quota = created.quota
            if quota is None:
                try:
                    quota = await provider.quota(http, created.credentials)
                except Exception:  # noqa: BLE001 - synced again before use
                    logger.debug("Quota read after creation failed", exc_info=True)
        await asyncio.to_thread(
            accounts.record_created, account_id, created.credentials, created.mailbox, quota
        )
    except CaptchaRequired as exc:
        await asyncio.to_thread(
            accounts.record_error,
            account_id,
            f"{provider.label} asked for a captcha; add this account by hand. {exc}",
        )
        raise
    except Exception as exc:
        await asyncio.to_thread(accounts.record_error, account_id, str(exc) or type(exc).__name__)
        raise


async def create_account(provider_name: str, temp_mail: str | None) -> int:
    """Create one account and wait for it. Returns its id."""
    provider = get_provider(provider_name)
    if not provider.supports_auto_accounts:
        raise ValueError(f"{provider.label} accounts cannot be created automatically")
    account_id = await asyncio.to_thread(
        accounts.create,
        provider=provider.name,
        label=f"Auto {provider.label}",
        origin="auto",
        status=accounts.CREATING,
        temp_mail_provider=temp_mail if provider.requires_mailbox else None,
    )
    await fill_account(account_id, provider.name, temp_mail)
    return account_id


async def start_accounts(provider_name: str, count: int, temp_mail: str | None) -> list[int]:
    """Write ``count`` rows and create them in the background, a few at a time."""
    provider = get_provider(provider_name)
    if not provider.supports_auto_accounts:
        raise ValueError(f"{provider.label} accounts cannot be created automatically")
    if provider.requires_mailbox:
        tempmail.get_provider(temp_mail)  # Unknown service: fail before writing rows.
    ids = [
        await asyncio.to_thread(
            accounts.create,
            provider=provider.name,
            label=f"Auto {provider.label}",
            origin="auto",
            status=accounts.CREATING,
            temp_mail_provider=temp_mail if provider.requires_mailbox else None,
        )
        for _ in range(count)
    ]
    # Temporary mail services rate limit per IP; two at a time stays polite.
    gate = asyncio.Semaphore(2)

    async def one(account_id: int) -> None:
        async with gate:
            try:
                await fill_account(account_id, provider.name, temp_mail)
            except Exception:  # noqa: BLE001 - recorded on the row
                logger.info("Auto account %s failed", account_id, exc_info=True)

    for account_id in ids:
        task = asyncio.create_task(one(account_id))
        _background.add(task)
        task.add_done_callback(_background.discard)
    return ids
