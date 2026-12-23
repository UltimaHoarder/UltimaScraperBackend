"""Delete an upload: its files on the host, then its records here.

The upload turns ``deleting`` at once, so parts not started yet skip
themselves. Its job is cancelled and running parts are given time to stop.
Then each part's files are deleted on its account (Mega: the files the part
uploaded, then folders that leaves empty; Gofile: the folders the part made),
and the account's quota is read again. Part 1's metadata files go with it. The records go only when every part
is cleaned up; otherwise the upload is ``delete_failed`` with the reasons,
and deleting it again retries the parts that remain.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable

import aiohttp

from . import accounts, store
from .providers import PartSession, get_provider

logger = logging.getLogger(__name__)

STOP_WAIT_SECONDS = 300.0
POLL_SECONDS = 2.0


async def _wait_for_parts(upload_id: int, timeout: float) -> bool:
    deadline = time.monotonic() + timeout
    while True:
        target = await asyncio.to_thread(store.load_for_delete, upload_id)
        if target is None or not any(part["status"] == store.RUNNING for part in target["parts"]):
            return True
        if time.monotonic() >= deadline:
            return False
        await asyncio.sleep(POLL_SECONDS)


async def delete_upload(
    upload_id: int,
    *,
    cancel_job: Callable[[str], Awaitable[None]] | None = None,
    stop_wait: float = STOP_WAIT_SECONDS,
) -> bool:
    """Delete the upload everywhere. True once its records are gone."""
    target = await asyncio.to_thread(store.load_for_delete, upload_id)
    if target is None:
        return True
    await asyncio.to_thread(store.set_upload_status, upload_id, store.DELETING, error=None)
    active = any(part["status"] in {store.PENDING, store.RUNNING} for part in target["parts"])
    if active and cancel_job is not None:
        # A resumed upload has several jobs; cancel each.
        for job_id in dict.fromkeys([*target.get("job_ids", []), target["job_id"]]):
            if not job_id:
                continue
            try:
                await cancel_job(job_id)
            except Exception:  # noqa: BLE001 - the job may be gone already
                logger.info("Cancelling job %s for upload %s failed", job_id, upload_id, exc_info=True)
    if not await _wait_for_parts(upload_id, stop_wait):
        await asyncio.to_thread(
            store.set_upload_status,
            upload_id,
            store.DELETE_FAILED,
            error="A part was still uploading after the job was cancelled; delete again once it stops",
        )
        return False

    target = await asyncio.to_thread(store.load_for_delete, upload_id)
    if target is None:
        return True
    provider = get_provider(target["provider"])
    errors: list[str] = []
    timeout = aiohttp.ClientTimeout(total=None, sock_connect=30, sock_read=300)
    async with aiohttp.ClientSession(timeout=timeout) as http:
        for part in target["parts"]:
            if part["account_id"] is None or not (part["files"] or part["remote_state"]):
                continue  # Nothing of this part reached a host.
            try:
                _, credentials = await asyncio.to_thread(accounts.credentials, part["account_id"])
            except LookupError:
                errors.append(f"Part {part['part_number']}: its account was removed, so its files cannot be deleted")
                continue
            session = PartSession(credentials=credentials, state=part["remote_state"])
            try:
                # Part 1 also holds the upload's metadata files.
                extra = [f["path"] for f in (part["remote_state"].get(store.METADATA_KEY) or {}).get("files", [])]
                files, folders = await provider.delete_part(
                    http, session, [*part["files"], *extra], part["remote_root"] or ""
                )
                logger.info(
                    "Upload %s part %s: deleted %d files and %d folders",
                    upload_id, part["part_number"], files, folders,
                )
                await asyncio.to_thread(store.mark_part_deleted, part["id"])
            except Exception as exc:  # noqa: BLE001 - reported on the upload
                errors.append(f"Part {part['part_number']}: {exc}")
                continue
            try:
                quota = await provider.quota(http, credentials)
                await asyncio.to_thread(accounts.record_quota, part["account_id"], quota, credentials.remote_account_id)
            except Exception:  # noqa: BLE001 - synced again later
                logger.debug("Quota read after delete failed", exc_info=True)
    if errors:
        await asyncio.to_thread(store.set_upload_status, upload_id, store.DELETE_FAILED, error="; ".join(errors)[:4000])
        return False
    await asyncio.to_thread(store.delete_upload_rows, upload_id)
    return True
