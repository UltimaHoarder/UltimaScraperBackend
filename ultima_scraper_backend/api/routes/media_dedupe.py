"""Finding media saved more than once and hardlinking the copies (Tools → Duplicate Media).

A scan reads every media id with more than one saved path, checks the files
and reports what hardlinking would free; nothing changes. A run links the
chosen media ids' duplicates, or every one, checking each file again first.
Both run in the background; their progress lives in Redis so every API process
reports the same scan and run. One scan per site and one run per backend at a
time. Mounts (or folders) on the ignore list are never read or linked by
either. See job_system/media_dedupe.py.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import time
from collections.abc import Callable, Coroutine, Iterable
from typing import Annotated, Any

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field

from ...job_system import media_dedupe
from ...models.backend import BackendInstance
from ..dependencies import get_backend_instance

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/dedupe", tags=["dedupe"])

_TTL_SECONDS = 7 * 24 * 3600
_LOCK_TTL_SECONDS = 600
_HEARTBEAT_SECONDS = 2.0
# A scan or run whose heartbeat is this old lost its process (a restart).
_STALE_SECONDS = 30.0
_local: dict[str, dict[str, Any]] = {}
_tasks: set[asyncio.Task[None]] = set()


class ApplyRequest(BaseModel):
    site_name: str = "OnlyFans"
    # The media ids to link; every duplicate on the site when left out.
    media_ids: list[int] | None = Field(default=None)


class IgnoredMounts(BaseModel):
    # Mount points or folders whose files the scan and runs leave alone.
    paths: list[str] = Field(default_factory=list[str])


def _redis(backend: BackendInstance) -> Any | None:
    manager = backend.redis
    if manager is None or not getattr(manager, "is_connected", False):
        return None
    return getattr(manager, "client", None)


def _scan_key(backend: BackendInstance, site_name: str) -> str:
    return f"ultimascraper:dedupe:{backend.instance_id}:scan:{site_name.casefold()}"


def _run_key(backend: BackendInstance) -> str:
    return f"ultimascraper:dedupe:{backend.instance_id}:run"


def _lock_key(backend: BackendInstance) -> str:
    return f"ultimascraper:dedupe:{backend.instance_id}:lock"


def _ignored_key(backend: BackendInstance) -> str:
    return f"ultimascraper:dedupe:{backend.instance_id}:ignored"


async def _ignored(backend: BackendInstance) -> tuple[str, ...]:
    redis = _redis(backend)
    if redis is None:
        raw = (_local.get(_ignored_key(backend)) or {}).get("paths")
        return tuple(raw or ())
    stored = await redis.get(_ignored_key(backend))
    return media_dedupe.normalise_ignored(json.loads(stored)) if stored else ()


def _control_key(key: str) -> str:
    return f"{key}:control"


async def _store(backend: BackendInstance, key: str, value: dict[str, Any]) -> None:
    redis = _redis(backend)
    if redis is None:
        _local[key] = value
        return
    await redis.set(key, json.dumps(value), ex=_TTL_SECONDS)


async def _load(backend: BackendInstance, key: str) -> dict[str, Any]:
    redis = _redis(backend)
    if redis is None:
        return dict(_local.get(key) or {})
    raw = await redis.get(key)
    return json.loads(raw) if raw else {}


async def _set_control(backend: BackendInstance, key: str, command: str | None) -> None:
    control = _control_key(key)
    redis = _redis(backend)
    if redis is None:
        if command is None:
            _local.pop(control, None)
        else:
            _local[control] = {"command": command}
        return
    if command is None:
        await redis.delete(control)
    else:
        await redis.set(control, command, ex=_TTL_SECONDS)


async def _control(backend: BackendInstance, key: str) -> str | None:
    control = _control_key(key)
    redis = _redis(backend)
    if redis is None:
        return (_local.get(control) or {}).get("command")
    raw = await redis.get(control)
    return raw.decode() if isinstance(raw, bytes) else raw


def _active(state: dict[str, Any]) -> bool:
    """Running, and its process still reporting in (not lost to a restart)."""
    beat = state.get("heartbeat_at") or state.get("started_at") or 0
    return bool(state.get("running")) and time.time() - beat < _STALE_SECONDS


def _start(coroutine: Coroutine[Any, Any, None]) -> None:
    task = asyncio.create_task(coroutine)
    _tasks.add(task)
    task.add_done_callback(_tasks.discard)


async def _work(
    backend: BackendInstance,
    key: str,
    state: dict[str, Any],
    groups_factory: Callable[[], Iterable[tuple[int, list[str]]]],
    *,
    apply: bool,
    ignored: tuple[str, ...] = (),
) -> None:
    """Run process_groups in a thread, reporting progress and obeying pause/cancel."""
    command: dict[str, str | None] = {"value": None}
    latest: dict[str, Any] = {}

    def checkpoint() -> None:
        while command["value"] != "cancel":
            if command["value"] != "pause":
                return
            time.sleep(0.5)
        raise media_dedupe.ScanCancelled

    def progress(report: media_dedupe.DedupeReport) -> None:
        latest["report"] = report.as_dict()

    async def watch() -> None:
        while True:
            command["value"] = await _control(backend, key)
            state.update(paused=command["value"] == "pause", heartbeat_at=time.time())
            if "report" in latest:
                state["progress"] = latest["report"]
            await _store(backend, key, state)
            if apply:
                redis = _redis(backend)
                if redis is not None:
                    await redis.expire(_lock_key(backend), _LOCK_TTL_SECONDS)
            await asyncio.sleep(_HEARTBEAT_SECONDS)

    mount_points = tuple(mount.path for mount in media_dedupe.list_mounts())
    watcher = asyncio.create_task(watch())
    try:
        report = await asyncio.to_thread(
            lambda: media_dedupe.process_groups(
                groups_factory(),
                apply=apply,
                checkpoint=checkpoint,
                on_progress=progress,
                ignored=ignored,
                mount_points=mount_points,
            )
        )
        state["result"] = report.as_dict()
        state["finished_at"] = time.time()
        state.pop("error", None)
    except media_dedupe.ScanCancelled:
        state["cancelled_at"] = time.time()
        if "report" in latest:
            state["partial"] = latest["report"]
    except Exception as exc:
        logger.exception("Duplicate media %s failed", "run" if apply else "scan")
        state["error"] = str(exc)
    finally:
        watcher.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await watcher
    state.update(running=False, paused=False)
    state.pop("progress", None)
    await _store(backend, key, state)
    await _set_control(backend, key, None)


async def _scan(backend: BackendInstance, site_name: str) -> None:
    key = _scan_key(backend, site_name)
    previous = await _load(backend, key)
    ignored = await _ignored(backend)
    state: dict[str, Any] = {
        "site_name": site_name,
        "running": True,
        "paused": False,
        "started_at": time.time(),
        "heartbeat_at": time.time(),
        # The last finished scan stays listed until this one finishes.
        "result": previous.get("result"),
        "finished_at": previous.get("finished_at"),
        "ignored_mounts": list(ignored),
    }
    await _store(backend, key, state)
    fetch = media_dedupe.site_batch_fetcher(site_name)
    await _work(
        backend, key, state, lambda: media_dedupe.iter_duplicate_groups(fetch), apply=False, ignored=ignored
    )


async def _run(backend: BackendInstance, site_name: str, media_ids: list[int] | None, token: str) -> None:
    key = _run_key(backend)
    ignored = await _ignored(backend)
    state: dict[str, Any] = {
        "site_name": site_name,
        "running": True,
        "paused": False,
        "started_at": time.time(),
        "heartbeat_at": time.time(),
        "media_ids": None if media_ids is None else len(media_ids),
        "ignored_mounts": list(ignored),
    }
    await _store(backend, key, state)

    def groups():
        if media_ids is None:
            return media_dedupe.iter_duplicate_groups(media_dedupe.site_batch_fetcher(site_name))
        return media_dedupe.site_chosen_groups(site_name, media_ids)

    try:
        await _work(backend, key, state, groups, apply=True, ignored=ignored)
    finally:
        redis = _redis(backend)
        if redis is not None:
            held = await redis.get(_lock_key(backend))
            if isinstance(held, bytes):
                held = held.decode()
            if held == token:
                await redis.delete(_lock_key(backend))


def _report(state: dict[str, Any]) -> dict[str, Any]:
    if state.get("running") and not _active(state):
        state.update(running=False, paused=False, interrupted=True)
    return state


@router.post("/scan", status_code=202)
async def scan(
    backend: Annotated[BackendInstance, Depends(get_backend_instance)], site_name: str = "OnlyFans"
) -> dict[str, Any]:
    """Look for media saved under more than one path; reads the files, so it can take hours."""
    key = _scan_key(backend, site_name)
    if _active(await _load(backend, key)):
        return {"started": False}
    await _set_control(backend, key, None)
    _start(_scan(backend, site_name))
    return {"started": True}


async def _command(backend: BackendInstance, key: str, command: str | None, what: str) -> dict[str, Any]:
    state = await _load(backend, key)
    if state.get("running") and not _active(state) and command == "cancel":
        # Its process is gone: nothing is left to stop.
        state.update(running=False, paused=False, cancelled_at=time.time())
        await _store(backend, key, state)
        return {"ok": True}
    if not _active(state):
        raise HTTPException(status_code=409, detail=f"No {what} is running")
    await _set_control(backend, key, command)
    return {"ok": True}


@router.post("/scan/{command}")
async def command_scan(
    command: str, backend: Annotated[BackendInstance, Depends(get_backend_instance)], site_name: str = "OnlyFans"
) -> dict[str, Any]:
    """Pause, resume or cancel the running scan; a cancelled scan keeps the last finished result."""
    if command not in {"pause", "resume", "cancel"}:
        raise HTTPException(status_code=404, detail="Unknown command")
    return await _command(backend, _scan_key(backend, site_name), None if command == "resume" else command, "scan")


@router.get("/scan")
async def get_scan(
    backend: Annotated[BackendInstance, Depends(get_backend_instance)], site_name: str = "OnlyFans"
) -> dict[str, Any]:
    """The running scan's progress and the last finished scan's result."""
    state = await _load(backend, _scan_key(backend, site_name)) or {"site_name": site_name, "running": False}
    return _report(state)


@router.post("/apply", status_code=202)
async def apply(request: ApplyRequest, backend: Annotated[BackendInstance, Depends(get_backend_instance)]) -> dict[str, Any]:
    """Hardlink the duplicates of the chosen media ids (all of them when none are given)."""
    if request.media_ids is not None and not request.media_ids:
        raise HTTPException(status_code=400, detail="Choose at least one media item")
    token = f"{time.time()}"
    redis = _redis(backend)
    if redis is not None:
        if not await redis.set(_lock_key(backend), token, nx=True, ex=_LOCK_TTL_SECONDS):
            raise HTTPException(status_code=409, detail="Duplicates are already being linked")
    elif _active(_local.get(_run_key(backend)) or {}):
        raise HTTPException(status_code=409, detail="Duplicates are already being linked")
    await _set_control(backend, _run_key(backend), None)
    _start(_run(backend, request.site_name, request.media_ids, token))
    return {"started": True}


@router.post("/apply/{command}")
async def command_apply(command: str, backend: Annotated[BackendInstance, Depends(get_backend_instance)]) -> dict[str, Any]:
    """Pause, resume or cancel the running link run; files already linked stay linked."""
    if command not in {"pause", "resume", "cancel"}:
        raise HTTPException(status_code=404, detail="Unknown command")
    return await _command(backend, _run_key(backend), None if command == "resume" else command, "run")


@router.get("/status")
async def status(backend: Annotated[BackendInstance, Depends(get_backend_instance)]) -> dict[str, Any]:
    """The current or last link run on this backend."""
    return _report(await _load(backend, _run_key(backend)))


@router.get("/mounts")
async def mounts(backend: Annotated[BackendInstance, Depends(get_backend_instance)]) -> dict[str, Any]:
    """The filesystems this backend sees, and which mounts or folders are ignored."""
    ignored = await _ignored(backend)
    return {
        "mounts": [
            {
                "path": mount.path,
                "fstype": mount.fstype,
                "source": mount.source,
                "ignored": media_dedupe.is_under(mount.path, ignored),
            }
            for mount in media_dedupe.list_mounts()
        ],
        "ignored": list(ignored),
    }


@router.put("/ignored-mounts")
async def set_ignored_mounts(
    request: IgnoredMounts, backend: Annotated[BackendInstance, Depends(get_backend_instance)]
) -> dict[str, Any]:
    """Replace the ignore list; it applies to the next scan or run, not one already going."""
    ignored = media_dedupe.normalise_ignored(request.paths)
    redis = _redis(backend)
    if redis is None:
        _local[_ignored_key(backend)] = {"paths": list(ignored)}
    else:
        await redis.set(_ignored_key(backend), json.dumps(list(ignored)))
    return {"ignored": list(ignored)}
