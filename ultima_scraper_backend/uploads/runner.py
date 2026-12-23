"""Run one part of an upload: encode where asked, upload, record each file.

A part without an account gets one created first. The account's free space
is read from the host before anything goes up; when the next file would not
fit, the rest of the part moves to a new overflow part (on another account
with room, or one created automatically when the upload allows it), which
this task adds to the job. Files already ``done`` are skipped, so a retried
or resumed part carries on where it stopped. A file that fails is recorded
and the part goes on; the part then ends ``completed_with_errors``.

Live progress (file, phase, percent, speed, time left) goes to Redis about
once a second through :class:`progress.PartProgress`.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import shutil
import time
from pathlib import Path
from typing import Any
from uuid import uuid4

import aiohttp

from . import accounts, autocreate, media_caps, metadata, store
from .encoding import (
    EncodeOptions,
    discard,
    disk_work_dir,
    encoder_family,
    is_gpu_encoder,
    prepare_upload,
)
from .layout import share_root
from .progress import ENCODING, SEARCHING, UPLOADING, PartProgress
from .providers import (
    AccountFull,
    CaptchaRequired,
    PartSession,
    ProviderError,
    RemoteFile,
    get_provider,
)

logger = logging.getLogger(__name__)

PROGRESS_FLUSH_SECONDS = 5.0
LINK_ATTEMPTS = 3
# Seconds between tries at creating a part's account; three tries in all.
ACCOUNT_RETRY_WAITS = (60.0, 180.0)
LINK_RETRY_SECONDS = 10.0


class _Progress:
    """Writes a part's uploaded bytes at most every few seconds."""

    def __init__(self, part_id: int) -> None:
        self.part_id = part_id
        self.pending = 0
        self.last = time.monotonic()

    def add(self, delta: int) -> None:
        self.pending += delta

    async def flush(self, force: bool = False) -> None:
        if self.pending and (force or time.monotonic() - self.last >= PROGRESS_FLUSH_SECONDS):
            delta, self.pending = self.pending, 0
            self.last = time.monotonic()
            await asyncio.to_thread(store.add_part_bytes, self.part_id, delta)


async def _account_for(part: dict[str, Any], upload: dict[str, Any]) -> int:
    if part["account_id"] is not None:
        return int(part["account_id"])
    options = upload["options"]
    if not options.get("allow_auto_accounts"):
        raise ProviderError("This part has no account and the upload does not create them")
    # A signup can fail for a while (DNS, a temp mail service, or the host
    # holding back one of several signups): try again with a fresh mailbox.
    for attempt, wait in enumerate((*ACCOUNT_RETRY_WAITS, None)):
        try:
            account_id = await autocreate.create_account(upload["provider"], options.get("temp_mail"))
            break
        except CaptchaRequired:
            raise  # Only a person can get past it.
        except Exception as exc:  # noqa: BLE001 - retried, then raised
            if wait is None:
                raise
            logger.info("Account for part %s failed (try %d): %s", part["id"], attempt + 1, exc)
            await asyncio.to_thread(
                store.update_part, part["id"], error=f"Creating an account failed, retrying: {str(exc)[:300]}"
            )
            await asyncio.sleep(wait)
    await asyncio.to_thread(store.update_part, part["id"], account_id=account_id, error=None)
    return account_id


async def _gpu_for(options: EncodeOptions) -> int | None:
    if not is_gpu_encoder(options.encoder):
        return None
    gpu = media_caps.pick_gpu(
        encoder_family(options.encoder), await asyncio.to_thread(media_caps.cached_gpus)
    )
    return gpu.index if gpu is not None and gpu.vendor == "nvidia" else None


async def _encode_file(options: EncodeOptions, source: Path, live: PartProgress) -> Any:
    def on_search(fraction: float | None, detail: str | None) -> None:
        live.update(percent=None if fraction is None else fraction * 100, detail=detail)

    def on_encode(fraction: float | None, detail: str | None) -> None:
        if live.current is not None and live.current.phase != ENCODING:
            live.phase(ENCODING)
        live.update(percent=None if fraction is None else fraction * 100, detail=detail)

    if options.mode == "crf_search":
        live.phase(SEARCHING, detail="Starting CRF search")
    else:
        live.phase(ENCODING, detail=f"Quality {options.quality}")
    return await prepare_upload(
        options, source, gpu_index=await _gpu_for(options), on_search=on_search, on_encode=on_encode
    )


async def _tick(live: PartProgress) -> None:
    while True:
        await live.publish()
        await asyncio.sleep(1.0)


async def run_part(
    part_id: int, *, backend_id: str | None = None, redis: Any | None = None
) -> dict[str, Any]:
    loaded = await asyncio.to_thread(store.load_part, part_id)
    if loaded is None:
        raise LookupError(f"Upload part {part_id} is gone")
    part, upload = loaded["part"], loaded["upload"]
    # Cancelled or failed parts run again: the job only hands a part out again
    # while it is still active (after a lost lease, a retry or a resume).
    if part["status"] in store.FINISHED_PARTS:
        return {"status": part["status"], "skipped": True}
    if upload.get("status") in store.REMOVING:
        # Being deleted: upload nothing more.
        return {"status": store.CANCELLED, "skipped": True}
    provider = get_provider(upload["provider"])
    encode_options = EncodeOptions.model_validate(upload["encode"]) if upload["encode"] else None
    # This run's token: a run the job has since given to another worker must
    # not write its status over the live one.
    token = uuid4().hex
    part["remote_state"] = {**(part["remote_state"] or {}), store.RUNNER_KEY: token}
    await asyncio.to_thread(
        store.update_part,
        part_id,
        status=store.RUNNING,
        error=None,
        backend_id=backend_id or part["backend_id"],
        remote_state=part["remote_state"],
    )
    progress = _Progress(part_id)
    live = PartProgress(redis, part_id)
    ticker = asyncio.create_task(_tick(live))
    spilled: dict[str, Any] | None = None
    failures = 0
    session: PartSession | None = None
    try:
        account_id = await _account_for(part, upload)
        _, credentials = await asyncio.to_thread(accounts.credentials, account_id)
        session = PartSession(credentials=credentials, state=part["remote_state"])
        timeout = aiohttp.ClientTimeout(total=None, sock_connect=30, sock_read=600)
        async with aiohttp.ClientSession(timeout=timeout) as http:
            quota = await provider.quota(http, credentials)
            await asyncio.to_thread(
                accounts.record_quota, account_id, quota, credentials.remote_account_id
            )
            room = None if quota.total is None else quota.total - quota.used - accounts.RESERVE_BYTES
            public = await asyncio.to_thread(accounts.get_public, account_id)
            if public and public.get("cap_bytes"):
                cap_room = int(public["cap_bytes"]) - quota.used - accounts.RESERVE_BYTES
                room = cap_room if room is None else min(room, cap_room)

            root = share_root(
                upload["directory_format"],
                site=upload["site"],
                user_id=upload["user_id"],
                username=upload["username"],
                part=part["part_number"],
            )
            await provider.ensure_folder(http, session, root)
            await asyncio.to_thread(
                store.update_part_if_current, part_id, token, remote_root=root, remote_state=session.state
            )

            files = await asyncio.to_thread(store.pending_files, part_id)
            for index, item in enumerate(files):
                if room is not None and item["upload_bytes"] > room:
                    rest = [f["id"] for f in files[index:]]
                    spilled = await _spill(part_id, upload, account_id, rest, item["upload_bytes"])
                    break
                source = Path(item["local_path"])
                if not source.is_file():
                    failures += 1
                    await asyncio.to_thread(
                        store.update_file, item["id"], status=store.FAILED, error="File is no longer on disk"
                    )
                    continue
                await asyncio.to_thread(store.update_file, item["id"], status=store.RUNNING, error=None)
                live.start_file(
                    item["id"], item["media_id"], Path(item["remote_path"]).name,
                    index=index + 1, count=len(files), size=item["upload_bytes"],
                )
                encoded: Path | None = None
                encode_info: dict[str, Any] | None = None
                try:
                    if item["encoded"] and encode_options is not None:
                        outcome = await _encode_file(encode_options, source, live)
                        encoded, encode_info = outcome.path, outcome.info
                    upload_path = encoded or source
                    size = upload_path.stat().st_size
                    if room is not None and size > room:
                        rest = [f["id"] for f in files[index:]]
                        spilled = await _spill(part_id, upload, account_id, rest, size)
                        break
                    remote_dir, _, remote_name = item["remote_path"].rpartition("/")
                    if encoded is not None:
                        remote_name = f"{Path(remote_name).stem}{encoded.suffix}"
                    sent = 0
                    live.phase(UPLOADING, total=size, detail=remote_name)
                    await live.publish(force=True)

                    def on_progress(total: int) -> None:
                        nonlocal sent
                        progress.add(total - sent)
                        sent = total
                        live.update(bytes_done=total)

                    await provider.upload_file(http, session, upload_path, remote_dir, remote_name, on_progress)
                    progress.add(size - sent)
                    live.finish_file(size)
                    await live.publish(force=True)
                    await progress.flush()
                    if room is not None:
                        room -= size
                    await asyncio.to_thread(accounts.add_used, account_id, size)
                    await asyncio.to_thread(
                        store.update_file,
                        item["id"],
                        status=store.DONE,
                        upload_bytes=size,
                        encoded=encoded is not None,
                        encode_info=encode_info,
                        # An encode can change the extension; deletes need the real name.
                        remote_path=f"{remote_dir}/{remote_name}",
                        error=None,
                    )
                    await asyncio.to_thread(store.update_part_if_current, part_id, token, remote_state=session.state)
                except AccountFull:
                    rest = [f["id"] for f in files[index:]]
                    spilled = await _spill(part_id, upload, account_id, rest, item["upload_bytes"])
                    break
                except (ProviderError, RuntimeError, OSError) as exc:
                    failures += 1
                    logger.warning("Upload of media %s failed: %s", item["media_id"], exc)
                    await asyncio.to_thread(
                        store.update_file, item["id"], status=store.FAILED, error=str(exc)[:2000],
                        encode_info=encode_info,
                    )
                    live.current = None
                finally:
                    if encoded is not None:
                        discard(encoded)

            await progress.flush(force=True)
            link, link_error = None, None
            if provider.supports_folder_links:
                link, link_error = await _share_link(provider, http, session, root)
        status = store.COMPLETED_WITH_ERRORS if failures or link_error else store.COMPLETED
        await asyncio.to_thread(
            store.update_part_if_current,
            part_id,
            token,
            status=status,
            share_link=link,
            remote_state=session.state,
            error=f"No share link: {link_error}" if link_error else None,
        )
    except asyncio.CancelledError:
        ticker.cancel()
        await live.clear()
        await progress.flush(force=True)
        await asyncio.to_thread(store.update_part_if_current, part_id, token, status=store.CANCELLED)
        await asyncio.to_thread(store.finish_upload_if_done, upload["id"])
        raise
    except Exception as exc:
        ticker.cancel()
        await live.clear()
        await progress.flush(force=True)
        # Left pending so a retry picks the part up again.
        await asyncio.to_thread(store.update_part_if_current, part_id, token, status=store.PENDING, error=str(exc)[:2000])
        raise
    finally:
        if session is not None:
            close_session = getattr(provider, "close_session", None)
            if close_session is not None:
                try:
                    await asyncio.shield(close_session(session))
                except BaseException:  # noqa: BLE001 - best-effort daemon cleanup
                    logger.debug("Provider session cleanup failed", exc_info=True)
    ticker.cancel()
    await live.clear()
    overall = await asyncio.to_thread(store.finish_upload_if_done, upload["id"])
    if overall in {store.COMPLETED, store.COMPLETED_WITH_ERRORS} and metadata.options(upload["options"])["enabled"]:
        # The last part to finish writes the metadata, so every file's place is known.
        await export_metadata(upload["id"])
    return {"status": status, "failures": failures, "spilled": spilled}


async def _share_link(
    provider: Any, http: aiohttp.ClientSession, session: PartSession, root: str
) -> tuple[str | None, str | None]:
    """The part folder's public link, retried; (None, reason) when it fails."""
    error = "unknown error"
    for attempt in range(LINK_ATTEMPTS):
        try:
            return await provider.share_link(http, session, root), None
        except ProviderError as exc:
            error = str(exc)
            logger.info("Share link for %s failed (try %d): %s", root, attempt + 1, exc)
            if attempt + 1 < LINK_ATTEMPTS:
                await asyncio.sleep(LINK_RETRY_SECONDS * (attempt + 1))
    return None, error


async def _spill(
    part_id: int,
    upload: dict[str, Any],
    account_id: int,
    file_ids: list[int],
    need_bytes: int,
) -> dict[str, Any]:
    """Move the rest of this part to an overflow part on another account."""
    other = await asyncio.to_thread(
        accounts.claim_unassigned, upload["provider"], {account_id}, need_bytes
    )
    if other is None and not upload["options"].get("allow_auto_accounts"):
        raise ProviderError(
            f"Account {account_id} is full and no other account has room for the rest of this part"
        )
    return await asyncio.to_thread(store.spill, part_id, file_ids, account_id=other)


LINK_CONCURRENCY = 3


async def link_missing(upload_id: int) -> dict[str, Any]:
    """Create the share links finished parts could not get when they ended,
    and the metadata when the upload wants it and part 1 has none.

    Raises LookupError when the upload is gone. Returns the part numbers
    linked, those that still failed (with why), and how the metadata went."""
    view = await asyncio.to_thread(store.get_upload, upload_id)
    if view is None:
        raise LookupError(f"Upload {upload_id} not found")
    provider = get_provider(view["provider"])
    todo = [] if not provider.supports_folder_links else [
        part
        for part in view["parts"]
        if part["status"] in {store.COMPLETED, store.COMPLETED_WITH_ERRORS}
        and not part["share_link"]
        and part["account_id"] is not None
        and part["remote_root"]
    ]
    linked: list[int] = []
    failed: list[dict[str, Any]] = []
    gate = asyncio.Semaphore(LINK_CONCURRENCY)
    timeout = aiohttp.ClientTimeout(total=None, sock_connect=30, sock_read=300)

    async def one(http: aiohttp.ClientSession, part: dict[str, Any]) -> None:
        async with gate:
            try:
                _, credentials = await asyncio.to_thread(accounts.credentials, part["account_id"])
            except LookupError:
                failed.append({"part": part["part_number"], "error": "its account was removed"})
                return
            session = PartSession(credentials=credentials, state={})
            try:
                link, error = await _share_link(provider, http, session, part["remote_root"])
            finally:
                close_session = getattr(provider, "close_session", None)
                if close_session is not None:
                    with contextlib.suppress(Exception):
                        await close_session(session)
            if link is None:
                failed.append({"part": part["part_number"], "error": error})
                await asyncio.to_thread(store.update_part, part["id"], error=f"No share link: {error}"[:2000])
                return
            status = store.COMPLETED_WITH_ERRORS if part["files"].get(store.FAILED) else store.COMPLETED
            await asyncio.to_thread(store.update_part, part["id"], share_link=link, status=status, error=None)
            linked.append(part["part_number"])

    if todo:
        async with aiohttp.ClientSession(timeout=timeout) as http:
            await asyncio.gather(*(one(http, part) for part in todo))
    await asyncio.to_thread(store.finish_upload_if_done, upload_id)
    return {
        "linked": sorted(linked),
        "failed": sorted(failed, key=lambda f: f["part"]),
        "metadata": await _metadata_if_missing(view),
    }


def metadata_missing(view: dict[str, Any]) -> bool:
    """Whether a finished upload that wants metadata has none on its host."""
    if not metadata.options(view.get("options"))["enabled"] or not view["parts"]:
        return False
    if view["status"] not in {store.COMPLETED, store.COMPLETED_WITH_ERRORS}:
        return False
    first = min(view["parts"], key=lambda p: p["part_number"])
    return not first.get("metadata_files")


async def _metadata_if_missing(view: dict[str, Any]) -> str | None:
    """"uploaded", "failed: …", or None when nothing was missing."""
    if not metadata_missing(view):
        return None
    error = await export_metadata(view["id"])
    return "uploaded" if error is None else f"failed: {error}"


async def export_metadata(upload_id: int) -> str | None:
    """Upload the metadata files into part 1's folder, replacing older ones.

    Returns None when they went up (or another run is writing them), else
    why not; the reason is also kept on part 1 as "No metadata: …"."""
    token = uuid4().hex
    if not await asyncio.to_thread(store.claim_metadata, upload_id, token):
        return None
    work = disk_work_dir() / f"metadata-{upload_id}-{token[:8]}"
    error: str | None = None
    uploaded: list[dict[str, Any]] | None = None
    session: PartSession | None = None
    provider: Any = None
    try:
        source = await asyncio.to_thread(store.export_source, upload_id)
        if source is None:
            return "the upload is gone"
        choice = metadata.options(source["options"])
        first = source["parts"][0] if source["parts"] else None
        if first is None or first["account_id"] is None or not first["remote_root"]:
            raise ProviderError("part 1 has no folder on its host yet")
        export = await asyncio.to_thread(metadata.build_export, upload_id)
        written = await asyncio.to_thread(metadata.write_files, export, work, sqlite=choice["sqlite"])
        provider = get_provider(source["provider"])
        _, credentials = await asyncio.to_thread(accounts.credentials, first["account_id"])
        session = PartSession(credentials=credentials, state=dict(first["remote_state"]))
        root = first["remote_root"]
        old = [
            RemoteFile(path=f["path"], id=f.get("id"))
            for f in (first["remote_state"].get(store.METADATA_KEY) or {}).get("files", [])
        ]
        timeout = aiohttp.ClientTimeout(total=None, sock_connect=30, sock_read=300)
        async with aiohttp.ClientSession(timeout=timeout) as http:
            if old:
                await provider.delete_files(http, session, old)
            await provider.ensure_folder(http, session, root)
            uploaded = []
            for path in written:
                remote_id = await provider.upload_file(http, session, path, root, path.name)
                uploaded.append({"path": f"{root}/{path.name}", "id": remote_id})
        logger.info("Upload %s: metadata in %s (%d media)", upload_id, root, len(export["media"]))
    except Exception as exc:  # noqa: BLE001 - kept on part 1, retried from the upload view
        error = str(exc)[:500] or exc.__class__.__name__
        logger.warning("Upload %s: metadata failed: %s", upload_id, error)
    finally:
        if session is not None and provider is not None:
            close_session = getattr(provider, "close_session", None)
            if close_session is not None:
                with contextlib.suppress(Exception):
                    await asyncio.shield(close_session(session))
        shutil.rmtree(work, ignore_errors=True)
        await asyncio.to_thread(store.finish_metadata, upload_id, token, files=uploaded, error=error)
        await asyncio.to_thread(store.finish_upload_if_done, upload_id)
    return error
