"""Uploads of performers' media to file hosts (Mega, Gofile).

Flow: pick a host, bring accounts (``/uploads/accounts``, or create them with
``/uploads/accounts/auto``), size a performer's media with filters
(``/uploads/estimate``), preview how it splits into parts across the
accounts (``/uploads/plan``), then start it (``POST /uploads``). Each part
runs as an ``upload`` task of the job the upload returns; pause, resume and
cancel go through the jobs API. See ``ultima_scraper_backend/uploads``.

Account secrets go in and come back only from ``/credentials``.
"""

from __future__ import annotations

import asyncio
from typing import Annotated, Any

import aiohttp
from fastapi import APIRouter, Depends, HTTPException, Query, Response
from pydantic import BaseModel, Field, field_validator

from ...config import UltimaScraperCollectionConfig
from ...sites import SUPPORTED_SITE_KEYS
from ...helpers.background_tasks import spawn_background_task
from ...uploads import accounts, autocreate, deletion, estimate, layout, media_caps, planner, progress, runner, store, tempmail
from ...uploads.encoding import EncodeOptions
from ...uploads.estimate import UploadFilters
from ...uploads.providers import AccountCredentials, ProviderError, describe_providers, get_provider
from ..dependencies import get_backend_instance, get_backend_manager, get_config

router = APIRouter(prefix="/uploads", tags=["uploads"])

ProviderName = Annotated[str, Field(pattern=r"^(mega|gofile)$")]


def _site(value: str) -> str:
    site = value.strip().lower()
    if site not in SUPPORTED_SITE_KEYS:
        raise ValueError(f"Unknown site {value!r}")
    return site


def _provider_or_400(name: str) -> Any:
    try:
        return get_provider(name)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


# ------------------------------------------------------------- reference


@router.get("/providers")
async def providers() -> dict[str, Any]:
    """Hosts, temporary mail services and the layout tokens the UI offers."""
    return {
        "providers": await asyncio.to_thread(describe_providers),
        "temp_mail": tempmail.describe_providers(),
        "default_temp_mail": tempmail.DEFAULT_PROVIDER,
        "default_directory_format": layout.DEFAULT_DIRECTORY_FORMAT,
        "directory_tokens": list(layout.UPLOAD_TOKENS),
        "content_types": list(estimate.CONTENT_TYPES),
        "content_values": list(estimate.CONTENT_VALUES),
        "media_types": list(estimate.MEDIA_TYPES),
    }


@router.get("/encoders")
async def encoders(backend_manager: Annotated[Any, Depends(get_backend_manager)]) -> dict[str, Any]:
    """Each backend's working encoders and GPU load, as last published."""
    redis = getattr(backend_manager, "redis", None)
    backends: list[dict[str, Any]] = []
    if redis is not None:
        try:
            backends = await media_caps.read_cluster(redis)
        except Exception:  # noqa: BLE001 - fall back to this host
            backends = []
    if not backends:
        backend_id = str(getattr(backend_manager, "instance_id", None) or "local")
        snapshot = await asyncio.to_thread(media_caps.capabilities_snapshot, backend_id)
        backends = [snapshot.to_dict()]
    return {"backends": backends}


# -------------------------------------------------------------- accounts


class AccountCreate(BaseModel):
    provider: ProviderName
    label: str | None = Field(default=None, max_length=255)
    email: str | None = Field(default=None, max_length=320)
    password: str | None = Field(default=None, max_length=1024)
    token: str | None = Field(default=None, max_length=1024)
    cap_bytes: int | None = Field(default=None, ge=0)
    verify: bool = Field(default=True, description="Read the account's quota now to check the login")


class AccountUpdate(BaseModel):
    label: str | None = Field(default=None, max_length=255)
    email: str | None = Field(default=None, max_length=320)
    password: str | None = Field(default=None, max_length=1024)
    token: str | None = Field(default=None, max_length=1024)
    cap_bytes: int | None = Field(default=None, ge=0)
    status: str | None = Field(default=None, pattern=r"^(active|disabled)$")


class AutoAccounts(BaseModel):
    provider: ProviderName
    count: int = Field(default=1, ge=1, le=20)
    temp_mail: str | None = None


async def _sync(account_id: int) -> dict[str, Any]:
    name, credentials = await asyncio.to_thread(accounts.credentials, account_id)
    provider = get_provider(name)
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=60)) as http:
            quota = await provider.quota(http, credentials)
    except Exception as exc:  # noqa: BLE001 - shown on the account
        await asyncio.to_thread(accounts.record_error, account_id, str(exc) or type(exc).__name__)
    else:
        await asyncio.to_thread(accounts.record_quota, account_id, quota, credentials.remote_account_id)
    return await asyncio.to_thread(accounts.get_public, account_id) or {}


@router.get("/accounts")
async def list_accounts(provider: str | None = None) -> list[dict[str, Any]]:
    return await asyncio.to_thread(accounts.list_accounts, provider)


@router.post("/accounts", status_code=201)
async def add_account(body: AccountCreate) -> dict[str, Any]:
    provider = _provider_or_400(body.provider)
    if provider.name == "mega" and not (body.email and body.password):
        raise HTTPException(status_code=422, detail="A Mega account needs its email and password")
    if provider.name == "gofile" and not body.token:
        raise HTTPException(status_code=422, detail="A Gofile account needs its API token")
    account_id = await asyncio.to_thread(
        accounts.create,
        provider=provider.name,
        label=body.label,
        email=body.email,
        password=body.password,
        token=body.token,
        cap_bytes=body.cap_bytes,
    )
    if body.verify:
        return await _sync(account_id)
    return await asyncio.to_thread(accounts.get_public, account_id) or {}


@router.patch("/accounts/{account_id}")
async def edit_account(account_id: int, body: AccountUpdate) -> dict[str, Any]:
    changes = body.model_dump(exclude_unset=True)
    result = await asyncio.to_thread(accounts.edit, account_id, changes)
    if result is None:
        raise HTTPException(status_code=404, detail="No such account")
    return result


@router.delete("/accounts/{account_id}", status_code=204)
async def remove_account(account_id: int) -> Response:
    if not await asyncio.to_thread(accounts.delete, account_id):
        raise HTTPException(status_code=404, detail="No such account")
    return Response(status_code=204)


@router.post("/accounts/{account_id}/sync")
async def sync_account(account_id: int) -> dict[str, Any]:
    if await asyncio.to_thread(accounts.get_public, account_id) is None:
        raise HTTPException(status_code=404, detail="No such account")
    return await _sync(account_id)


@router.get("/accounts/{account_id}/credentials")
async def account_credentials(account_id: int) -> dict[str, Any]:
    """The login, for signing in to the host (Mega parts have no share link)."""
    result = await asyncio.to_thread(accounts.reveal_credentials, account_id)
    if result is None:
        raise HTTPException(status_code=404, detail="No such account")
    return result


@router.post("/accounts/auto", status_code=202)
async def auto_accounts(body: AutoAccounts) -> dict[str, Any]:
    """Create accounts in the background; poll ``/accounts`` for their status."""
    provider = _provider_or_400(body.provider)
    if not provider.available():
        raise HTTPException(status_code=409, detail=f"{provider.label} tools are not installed on this backend")
    try:
        ids = await autocreate.start_accounts(provider.name, body.count, body.temp_mail)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"account_ids": ids}


# ------------------------------------------------------- estimate & plan


class EstimateRequest(BaseModel):
    site: str
    user_id: int
    filters: UploadFilters = Field(default_factory=UploadFilters)

    @field_validator("site")
    @classmethod
    def _known_site(cls, value: str) -> str:
        return _site(value)


class PlanRequest(EstimateRequest):
    provider: ProviderName
    directory_format: str = Field(default=layout.DEFAULT_DIRECTORY_FORMAT, min_length=1, max_length=512)
    encode: EncodeOptions | None = None
    account_ids: list[int] | None = Field(default=None, description="Only these accounts (empty: none, so only new ones); all usable ones when unset")
    allow_auto_accounts: bool = False
    temp_mail: str | None = None
    backend_ids: list[str] | None = Field(default=None, description="Spread parts over these backends; any when unset")
    metadata: bool = Field(default=True, description="Upload metadata.json (posts, messages, stories) into part 1's folder")
    metadata_sqlite: bool = Field(default=False, description="Also upload the metadata as metadata.db (SQLite)")


@router.post("/estimate")
async def estimate_size(body: EstimateRequest) -> dict[str, Any]:
    """Downloaded media of the performer by content type, paid/free and media type."""

    def run() -> dict[str, Any]:
        with estimate.site_session(body.site) as session:
            username = estimate.performer_username(session, body.user_id)
            if username is None:
                raise LookupError
            rows = estimate.load_media(session, body.user_id)
        return {"site": body.site, "user_id": body.user_id, "username": username, **estimate.summarize(rows, body.filters)}

    try:
        return await asyncio.to_thread(run)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail="No such performer") from exc


async def _plan(body: PlanRequest, config: UltimaScraperCollectionConfig) -> planner.Plan:
    problems = layout.validate_format(body.directory_format)
    if problems:
        raise HTTPException(status_code=422, detail="; ".join(problems))
    _provider_or_400(body.provider)
    if body.encode is not None and body.encode.enabled:
        backends = (await encoders(get_backend_manager()))["backends"]
        known = {encoder["name"] for backend in backends for encoder in backend.get("encoders", [])}
        if known and body.encode.encoder not in known:
            raise HTTPException(status_code=422, detail=f"No backend reports the encoder {body.encode.encoder}")
        if body.encode.mode == "crf_search" and not any(
            body.encode.metric in (backend.get("quality_metrics") or []) for backend in backends
        ):
            raise HTTPException(
                status_code=422,
                detail=f"No backend can run a CRF search scored by {body.encode.metric.upper()} (needs ab-av1"
                + (" and an ffmpeg with libvmaf)" if body.encode.metric == "vmaf" else ")"),
            )
    try:
        return await planner.build_plan(
            site=body.site,
            user_id=body.user_id,
            provider=body.provider,
            filters=body.filters,
            directory_format=body.directory_format,
            encode=body.encode,
            account_ids=body.account_ids,
            allow_auto_accounts=body.allow_auto_accounts,
            config=config,
        )
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@router.post("/plan")
async def plan_upload(
    body: PlanRequest, config: Annotated[UltimaScraperCollectionConfig, Depends(get_config)]
) -> dict[str, Any]:
    """How the selection would split into parts. Changes nothing."""
    return planner.summary(await _plan(body, config))


@router.post("", status_code=201)
async def start_upload(
    body: PlanRequest, config: Annotated[UltimaScraperCollectionConfig, Depends(get_config)]
) -> dict[str, Any]:
    plan = await _plan(body, config)
    if plan.result.unplaceable and not plan.result.parts:
        raise HTTPException(status_code=409, detail="No account has room for any of the selected files")
    try:
        created = await asyncio.to_thread(
            store.create_upload,
            plan,
            filters=body.filters,
            encode=body.encode,
            backend_ids=body.backend_ids,
            options={
                "allow_auto_accounts": body.allow_auto_accounts,
                "temp_mail": body.temp_mail,
                "account_ids": body.account_ids,
                "backend_ids": body.backend_ids,
                "metadata": {"enabled": body.metadata, "sqlite": body.metadata and body.metadata_sqlite},
            },
        )
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return {**created, "plan": planner.summary(plan)}


@router.get("")
async def list_uploads(
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
    site: str | None = None,
    user_id: int | None = None,
) -> dict[str, Any]:
    result = await asyncio.to_thread(store.list_uploads, limit=limit, offset=offset, site=site, user_id=user_id)
    for item in result["items"]:
        await _with_live(item)
    return result


async def _with_live(upload: dict[str, Any]) -> dict[str, Any]:
    """Add each running part's live progress (file, phase, percent, speed)."""
    running = [part["id"] for part in upload["parts"] if part["status"] == store.RUNNING]
    live = await progress.read_live(getattr(get_backend_manager(), "redis", None), running)
    for part in upload["parts"]:
        part["live"] = live.get(part["id"])
    return upload


@router.get("/{upload_id}")
async def get_upload(upload_id: int) -> dict[str, Any]:
    result = await asyncio.to_thread(store.get_upload, upload_id)
    if result is None:
        raise HTTPException(status_code=404, detail="No such upload")
    return await _with_live(result)


@router.delete("/{upload_id}", status_code=202)
async def delete_upload(
    upload_id: int,
    backend: Annotated[Any, Depends(get_backend_instance)],
) -> dict[str, Any]:
    """Delete the upload's files from the host, then the upload.

    Runs in the background: the upload shows ``deleting`` and disappears once
    every part is cleaned up, or turns ``delete_failed`` with the reasons
    (deleting again retries). A running upload is cancelled first."""
    current = await asyncio.to_thread(store.get_upload, upload_id)
    if current is None:
        raise HTTPException(status_code=404, detail="No such upload")
    # Deleting is safe to repeat, so a delete cut short by a restart can
    # simply be asked for again.
    await asyncio.to_thread(store.set_upload_status, upload_id, store.DELETING, error=None)

    async def cancel(job_id: str) -> None:
        from .jobs import cancel_job

        try:
            await cancel_job(job_id, backend=backend)
        except HTTPException as exc:
            if exc.status_code not in {400, 404, 409}:
                raise

    spawn_background_task(
        deletion.delete_upload(upload_id, cancel_job=cancel),
        name=f"delete-upload-{upload_id}",
    )
    return {"id": upload_id, "status": store.DELETING}


@router.post("/{upload_id}/links")
async def link_missing(upload_id: int) -> dict[str, Any]:
    """Create the share links finished parts are missing."""
    try:
        return await runner.link_missing(upload_id)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@router.post("/{upload_id}/resume")
async def resume_upload(upload_id: int) -> dict[str, Any]:
    """Run the upload's stopped parts again (as a new job); running ones are left alone."""
    try:
        return await asyncio.to_thread(store.resume_upload, upload_id)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.get("/{upload_id}/files")
async def upload_files(
    upload_id: int,
    part_id: int | None = None,
    status: str | None = None,
    limit: Annotated[int, Query(ge=1, le=1000)] = 200,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> list[dict[str, Any]]:
    return await asyncio.to_thread(
        store.list_files, upload_id, part_id=part_id, status=status, limit=limit, offset=offset
    )


__all__ = ["AccountCredentials", "ProviderError", "router"]
